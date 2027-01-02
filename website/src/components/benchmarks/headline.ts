import {isRanked, PRIMARY, variantOf, type Entrant, type Row} from '../Results/data.ts';

/** Each system's default setup among `rows`. A system with no ranked result for it has no lane. */
export function headlineLanes(rows: Row[], entrants: Entrant[]): Row[] {
  const byId = new Map(entrants.map((e) => [e.entrant.id, e]));
  return rows.filter((r) => variantOf(byId.get(r.entrant), r.variant_id)?.default && isRanked(r) && r.metrics[PRIMARY]);
}

/** The lane of the system that the benchmark's author also writes. */
export function vendorLane(lanes: Row[], entrants: Entrant[]): Row | undefined {
  const ours = new Set(entrants.filter((e) => e.entrant.vendor === 'self').map((e) => e.entrant.id));
  return lanes.find((r) => ours.has(r.entrant));
}
