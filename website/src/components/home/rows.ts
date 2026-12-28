import {CONNECTORS, statusOf, type Connector, type Role, type Shipping} from '../../data/connectors.ts';
import {GROUPS} from '../Connectors/groups.ts';

export type RoleRow = {role: Role; title: string; ready: Shipping[]; planned: string[]};

/** Every role with the connectors release `version` ships and the ones that have a milestone. */
export function roleRows(version: string, all: Connector[] = CONNECTORS): RoleRow[] {
  return GROUPS.map(({role, title}) => {
    const of = all.filter((c) => c.role === role);
    return {
      role,
      title,
      ready: of.filter((c): c is Shipping => 'since' in c && statusOf(c, version) === 'ready'),
      planned: of.filter((c) => statusOf(c, version) === 'planned').map((c) => c.name),
    };
  });
}

/** What the hero says of the measured speed, in rows a second per core. Below a million it says nothing. */
export function speedClaim(perCore: number | undefined): string | null {
  return perCore !== undefined && perCore >= 1e6 ? 'over a million rows a second per core' : null;
}
