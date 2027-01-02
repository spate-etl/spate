// Row selection for the benchmarks page, kept free of `@docusaurus/*` so `node --test` can load it.
import {variantOf, type Attempt, type Entrant, type Env, type Row} from '../Results/data.ts';
import {modeOf} from '../Results/model.ts';

/**
 * The comparability group the site shows: the one in which most active systems tried their default
 * setup, and the newest of those on a tie. A try that failed counts, so a failure in the newest run
 * shows on the page. Without that, the page would return to an older figure.
 *
 * Only a drain measures how fast a system can go, so a group in another mode is never shown. Results
 * from hardware the project does not control are shown only when there are no others.
 */
export function displayedGroup(rows: Row[], attempts: Attempt[], entrants: Entrant[], environments: Env[]): string | null {
  const active = new Map(entrants.filter((e) => e.entrant.status === 'active').map((e) => [e.entrant.id, e]));
  const own = new Set(environments.filter((e) => e.class === 'authoritative').map((e) => e.id));
  const groups = new Map<string, {own: boolean; tried: Set<string>; newest: number}>();
  for (const x of [...rows, ...attempts]) {
    const mode = modeOf(x.group);
    if (mode !== null && mode !== 'drain') continue;
    const g = groups.get(x.group) ?? {own: own.has(x.env_id), tried: new Set<string>(), newest: 0};
    groups.set(x.group, g);
    if (!variantOf(active.get(x.entrant), x.variant_id)?.default) continue;
    g.tried.add(x.entrant);
    g.newest = Math.max(g.newest, x.ts_ms);
  }
  const [best] = [...groups].sort(
    ([ak, a], [bk, b]) =>
      Number(b.own) - Number(a.own) || b.tried.size - a.tried.size || b.newest - a.newest || ak.localeCompare(bk),
  );
  return best?.[0] ?? null;
}
