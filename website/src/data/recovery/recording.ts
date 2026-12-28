/**
 * What `cargo xtask bench recovery` writes, and the figures a page states from it. Times are
 * milliseconds from the start of the recording, and a batch from before it has a negative one.
 */
export type Conditions = {
  /** `git describe` of the last commit that changed the engine or the example. */
  spate: string;
  kafka: string;
  clickhouse: string;
  cpu: string;
  cores: number;
  date: string;
  records_per_second: number;
  partitions: number;
};

export type Recording = {
  scenario: 'outage' | 'kill' | 'stop';
  conditions: Conditions;
  length_ms: number;
  /** Records the source topic holds. */
  produced: number;
  /** Rows in the destination table, and how many different records they are. */
  rows: number;
  distinct: number;
  events: {at_ms: number; what: string}[];
  /** Time, records waiting at the source, and whether the source was paused. The outage alone has them. */
  waiting?: [number, number, boolean][];
  /** Time, rows, and how many of them an earlier batch already held. */
  batches: [number, number, number][];
};

const count = (n: number): string => n.toLocaleString('en-US');
/** The space does not break, so a figure keeps its unit on the line. */
const seconds = (ms: number): string => `${(ms / 1000).toFixed(1)}\u00a0s`;

/** When `what` happened. Throws when the recording has no such event. */
function at(r: Recording, what: string): number {
  const found = r.events.find((e) => e.what === what);
  if (!found) throw new Error(`the ${r.scenario} recording has no "${what}"`);
  return found.at_ms;
}

/** The records that were produced and never reached the table. */
export function lost(r: Recording): number {
  return r.produced - r.distinct;
}

/** Where the records ended up. */
function landed(r: Recording): string {
  const missing = lost(r);
  const repeated = r.rows - r.distinct;
  const gone = missing === 0 ? 'No record was lost' : `${count(missing)} records were lost`;
  const twice = repeated === 0 ? 'none was written twice' : `${count(repeated)} were written twice`;
  return `${count(r.produced)} records were produced. ${gone}, and ${twice}.`;
}

/** The first batch that landed after `from`, as a time after it. */
function resumed(r: Recording, restart: number, from: number): string {
  const first = r.batches.find(([t]) => t >= restart);
  if (!first) throw new Error(`the ${r.scenario} recording has no batch after the restart`);
  return seconds(first[0] - from);
}

export type Outage = {
  /** When the destination went down, the source paused, the destination came back and the backlog was gone. */
  down: number;
  paused: number;
  back: number;
  clear: number;
  /** The most records that waited at the source. */
  most: number;
};

/** The moments of an outage. Throws when the recording lacks one. */
export function outageOf(r: Recording): Outage {
  const down = at(r, 'destination down');
  const back = at(r, 'destination back');
  const waiting = r.waiting ?? [];
  const paused = waiting.find(([t, , p]) => t >= down && p);
  const most = Math.max(...waiting.map(([, n]) => n));
  const usual = Math.max(...waiting.filter(([t]) => t < down).map(([, n]) => n));
  const clear = waiting.find(([t, n]) => t >= back && n <= usual);
  if (!paused || !clear) throw new Error('the outage recording has no pause, or ends before the backlog clears');
  return {down, paused: paused[0], back, clear: clear[0], most};
}

function outage(r: Recording): string {
  const {down, paused, back, clear, most} = outageOf(r);
  return (
    `The destination was down for ${seconds(back - down)}. The source paused ${seconds(paused - down)} after it went down, ` +
    `and up to ${count(most)} records waited at the source. ` +
    `The backlog was gone ${seconds(clear - back)} after the destination came back.`
  );
}

function kill(r: Recording): string {
  const killed = at(r, 'killed');
  const restarted = at(r, 'restarted');
  return `A new process started ${seconds(restarted - killed)} after the kill. Its first batch landed ${resumed(r, restarted, killed)} after the kill.`;
}

function stop(r: Recording): string {
  const asked = at(r, 'asked to stop');
  const exited = at(r, 'exited');
  const restarted = at(r, 'restarted');
  return (
    `The process exited ${seconds(exited - asked)} after the request, and a new one started ${seconds(restarted - exited)} later. ` +
    `Its first batch landed ${resumed(r, restarted, asked)} after the request.`
  );
}

/** The recording in words: every figure the chart shows, read from the same data. */
export function describe(r: Recording): string {
  const what = {outage, kill, stop}[r.scenario](r);
  return `${what} ${landed(r)}`;
}
