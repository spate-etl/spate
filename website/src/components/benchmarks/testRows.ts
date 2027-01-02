// Rows and entrants for the tests in this directory. The ids are fictional.
import type {Entrant, Metric, Row} from '../Results/data.ts';

export const entrant = (id: string, vendor = 'other', over: Partial<Entrant['entrant']> = {}): Entrant => ({
  entrant: {id, vendor, name: id, status: 'active', runtime: 'native', licence: 'Apache-2.0', ...over},
  variants: [{id: 'default', default: true}, {id: 'fast'}],
});

/** A reading, with runs that all agree unless `lo` and `hi` are given. */
export const metric = (value: number, lo = value, hi = value): Metric => ({
  value, lo, hi, values: [lo, value, hi], unit: 'records/s', higher_is_better: true, n: 3, spread: 0,
});

export const row = (id: string, metrics: Record<string, Metric>, over: Partial<Row> = {}): Row => ({
  key: `${id}-${over.variant_id ?? 'default'}-${over.group ?? 'shown'}`, entrant: id, group: 'shown', sitting: 'run',
  variant_id: 'default', version: '1.0', commit: null, env_id: 'host', harness_version: 3, dataset_version: 'corpus',
  ts_ms: 1000, status: 'ok', approach: 'realistic', wire_format: 'native', reps_counted: 3, flags: [], landed_rows: null,
  messages: null, explanations: [], metrics, ...over,
});
