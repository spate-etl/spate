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
const seconds = (ms: number): string => `${(ms / 1000).toFixed(1)} s`;

/** When `what` happened. Throws when the recording has no such event. */
function at(r: Recording, what: string): number {
  const found = r.events.find((e) => e.what === what);
  if (!found) throw new Error(`the ${r.scenario} recording has no "${what}"`);
  return found.at_ms;
}

/** Where the records ended up. */
function landed(r: Recording): string {
  const missing = r.produced - r.distinct;
  const repeated = r.rows - r.distinct;
  const lost = missing === 0 ? 'No record was lost' : `${count(missing)} records were lost`;
  const twice = repeated === 0 ? 'none was written twice' : `${count(repeated)} were written twice`;
  return `${count(r.produced)} records were produced. ${lost}, and ${twice}.`;
}

/** The first batch that landed after `from`, as a time after it. */
function resumed(r: Recording, restart: number, from: number): string {
  const first = r.batches.find(([t]) => t >= restart);
  if (!first) throw new Error(`the ${r.scenario} recording has no batch after the restart`);
  return seconds(first[0] - from);
}

function outage(r: Recording): string {
  const down = at(r, 'destination down');
  const back = at(r, 'destination back');
  const waiting = r.waiting ?? [];
  const paused = waiting.find(([t, , p]) => t >= down && p);
  const most = Math.max(...waiting.map(([, n]) => n));
  const usual = Math.max(...waiting.filter(([t]) => t < down).map(([, n]) => n));
  const clear = waiting.find(([t, n]) => t >= back && n <= usual);
  if (!paused || !clear) throw new Error('the outage recording has no pause, or ends before the backlog clears');
  return (
    `The destination was down for ${seconds(back - down)}. The source paused ${seconds(paused[0] - down)} after it went down, ` +
    `and up to ${count(most)} records waited at the source. ` +
    `The backlog was gone ${seconds(clear[0] - back)} after the destination came back.`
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
