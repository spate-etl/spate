import type {Connector, Role, Status} from '../../data/connectors';

export type Row = Connector & {status: Status};

export const LABEL: Record<Status, string> = {ready: 'Ready', planned: 'Planned', open: 'Open to proposals'};
export const STATUSES = Object.keys(LABEL) as Status[];

/** The words of each role a search matches. The docs call a work queue a feed. */
const ROLE_WORDS: Record<Role, string> = {
  source: 'source',
  sink: 'sink',
  'work queue': 'work queue feed',
  format: 'format',
};

export type Selection = {
  /** Whether each row shows, by its index. */
  on: boolean[];
  /** Rows the query matches and a cleared status hides, per status. */
  hidden: Record<Status, number>;
};

/** A row matches when its name, its other names, its text and its role hold every word of the query. */
export function select(rows: Row[], query: string, shown: Record<Status, boolean>): Selection {
  const words = query.toLowerCase().split(/\s+/).filter(Boolean);
  const hidden = {ready: 0, planned: 0, open: 0};
  const on = rows.map((row) => {
    const text = `${row.name} ${row.summary} ${row.note ?? ''} ${row.also ?? ''} ${ROLE_WORDS[row.role]}`.toLowerCase();
    if (!words.every((w) => text.includes(w))) return false;
    if (!shown[row.status]) hidden[row.status] += 1;
    return shown[row.status];
  });
  return {on, hidden};
}

/** The line above the list. Hidden matches are named during a search only: the checkboxes carry the totals. */
export function resultLine({on, hidden}: Selection, query: string): string {
  const count = on.filter(Boolean).length;
  const noun = count === 1 ? 'connector' : 'connectors';
  if (!query.trim()) return `${count} ${noun}`;
  const rest = STATUSES.filter((s) => hidden[s]).map((s) => `${hidden[s]} ${LABEL[s].toLowerCase()}`);
  if (!count && !rest.length) return 'No match. The end of this page says what is not planned and how to propose a connector.';
  return `${count} ${noun} found${rest.length ? `. Hidden: ${rest.join(', ')}` : ''}`;
}
