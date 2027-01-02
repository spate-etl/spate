// The name and the meaning of each metric. This module imports nothing, so
// `node --test` can load it.
//
// NOTHING IN THIS FILE MAY BRANCH ON AN ENTRANT ID. `neutrality.test.js`
// enforces that.

export type Placement = 'default' | 'available' | 'detail';

export type MetricSpec = {
  id: string;
  label: string;
  gloss: string;
  placement: Placement;
};

/**
 * The metric catalogue. A system's profile page shows the first three `default`
 * metrics in its table, and names the others that the system reports. A metric
 * that is not listed has no place on the site.
 */
const CATALOGUE_LIST: MetricSpec[] = [
  // ---- default -----------------------------------------------------------
  {
    id: 'rows_per_s_per_core',
    label: 'Throughput per core',
    gloss:
      'Rows landed per second per mean core occupied — the one-sentence goal of the fairness contract, read literally. Exactly 1e6 / CPU per row.',
    placement: 'default',
  },
  {
    id: 'rows_per_s',
    label: 'Throughput',
    gloss: 'Rows landed in ClickHouse per second, from SELECT count() outside the system.',
    placement: 'default',
  },
  {
    id: 'cores_used',
    label: 'Cores used',
    gloss: 'Mean cores over the measured window, against the data-plane envelope.',
    placement: 'default',
  },
  {
    id: 'peak_anon_bytes',
    label: 'Peak memory',
    gloss:
      'Peak anonymous memory under a deliberately generous 96 GiB cap — what a system chooses to use, not a minimum footprint.',
    placement: 'default',
  },
  {
    id: 'duplicate_rows',
    label: 'Duplicate rows',
    gloss:
      'Exact duplicates of (batch_id, event_seq) within a bounded window of the corpus — a rate indicator, not a total.',
    placement: 'default',
  },

  // ---- available ---------------------------------------------------------
  {
    id: 'cpu_us_per_row',
    label: 'CPU per row',
    gloss:
      'cgroup v2 CPU microseconds per landed row. The same measurement as throughput per core, inverted — not a second reading of it.',
    placement: 'available',
  },
  {
    id: 'data_plane_cores_used',
    label: 'Cores, data plane',
    gloss:
      'Mean cores excluding any control plane. The stricter figure, for a reader who rejects the control-plane accounting.',
    placement: 'available',
  },
  {
    id: 'data_plane_peak_anon_bytes',
    label: 'Peak memory, data plane',
    gloss: 'Peak anonymous memory excluding any control plane.',
    placement: 'available',
  },
  {
    id: 'peak_charged_bytes',
    label: 'Peak charged memory',
    gloss: 'cgroup memory.peak — everything the kernel charged, page cache included.',
    placement: 'available',
  },
  {
    id: 'throttled_us',
    label: 'Throttled',
    gloss: 'Microseconds the CPU quota stopped the system from running.',
    placement: 'available',
  },
  {
    id: 'ch_cpu_us_per_row',
    label: 'ClickHouse CPU per row',
    gloss:
      'Server-side CPU per landed row — the work a wire format moved into the database rather than out of it.',
    placement: 'available',
  },
  {
    id: 'gc_pause_p99_us',
    label: 'GC pause p99',
    gloss:
      ' 99th-percentile stop-the-world pause. Absent on a runtime with no collector, and an absence is not a zero.',
    placement: 'available',
  },

  // ---- detail ------------------------------------------------------------
  {id: 'ch_cpu_us', label: 'ClickHouse CPU', gloss: 'Total server-side CPU over the window.', placement: 'detail'},
  {
    id: 'ch_cpu_us_per_written_row',
    label: 'ClickHouse CPU per written row',
    gloss: 'Server-side CPU per row the server itself wrote, before deduplication.',
    placement: 'detail',
  },
  {id: 'ch_cpu_wait_us', label: 'ClickHouse CPU wait', gloss: 'Server-side time spent waiting rather than running.', placement: 'detail'},
  {id: 'ch_inserted_bytes', label: 'Bytes inserted', gloss: 'Bytes the server received on the insert path.', placement: 'detail'},
  {id: 'ch_rows_per_insert', label: 'Rows per insert', gloss: 'Mean batch size as the server saw it.', placement: 'detail'},
  {id: 'ch_written_rows', label: 'Rows written server-side', gloss: 'Rows the server wrote, excluding background merges.', placement: 'detail'},
  {id: 'gc_pause_max_us', label: 'GC pause max', gloss: 'Longest stop-the-world pause in the window.', placement: 'detail'},
  {id: 'gc_pause_p999_us', label: 'GC pause p99.9', gloss: '99.9th-percentile stop-the-world pause.', placement: 'detail'},
  {id: 'gc_pause_total_us', label: 'GC pause total', gloss: 'Total stop-the-world time in the window.', placement: 'detail'},
  {id: 'jvm_heap_committed_peak_bytes', label: 'JVM heap committed peak', gloss: 'Peak heap the runtime committed from the OS.', placement: 'detail'},
  {id: 'jvm_heap_configured_bytes', label: 'JVM heap configured', gloss: 'Configured maximum heap.', placement: 'detail'},
  {id: 'jvm_heap_live_peak_bytes', label: 'JVM heap live peak', gloss: 'Peak live set after collection.', placement: 'detail'},
];

const BY_ID = new Map(CATALOGUE_LIST.map((m) => [m.id, m]));

export const CATALOGUE: readonly MetricSpec[] = CATALOGUE_LIST;

/** The metric that arms are ranked by. */
export const PRIMARY_COLUMN = CATALOGUE_LIST[0].id;

/**
 * A readable label for a metric the catalogue has never heard of.
 *
 * Deliberately mechanical. A guessed gloss would be the site asserting something
 * about a measurement it does not know, which is exactly the failure this whole
 * surface is arranged to avoid — so an unknown metric gets its name tidied and
 * no explanation at all.
 */
export function humaniseMetric(id: string): string {
  const words = id.replace(/_(us|bytes|ms|s)$/, '').split('_').filter(Boolean);
  if (!words.length) return id;
  return words.join(' ').replace(/^./, (c) => c.toUpperCase());
}

/** The catalogue entry for a metric, synthesising one for anything unlisted. */
export function specOf(id: string): MetricSpec {
  return BY_ID.get(id) ?? {id, label: humaniseMetric(id), gloss: '', placement: 'detail'};
}
