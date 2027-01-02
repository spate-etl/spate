/**
 * The mode a comparability group was measured in, read back off its key.
 *
 * Mode splits groups — `rows_per_s` means "how fast can this go" in drain and
 * "the rate we asked for" in sustained, so the two are never drawn on one axis —
 * but the plugin does not surface it as its own field. It is a component of the
 * group key, and `plugins/bench-data/index.test.js` pins it there as a component
 * rather than as a suffix, so reading it back is safe against the key growing.
 */
export function modeOf(groupKey: string): string | null {
  const part = groupKey.split('|').find((p) => p.startsWith('mode-'));
  const mode = part?.slice('mode-'.length);
  return !mode || mode === '?' ? null : mode;
}
