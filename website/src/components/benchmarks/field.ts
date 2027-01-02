import {usePluginData} from '@docusaurus/useGlobalData';

import {EMPTY, type Attempt, type Data, type Entrant, type Env, type Row} from '../Results/data';
import {displayedGroup} from './select';

export type Field = {
  rows: Row[];
  attempts: Attempt[];
  entrants: Entrant[];
  environments: Env[];
  /** Events in each message, from the workload's own file. */
  eventsPerMessage: number | null;
  basePath: string;
  repoUrl: string;
};

/** The results the site shows: one comparability group, with what it needs to describe them. */
export function useField(): Field {
  const data = (usePluginData('bench-data') as Data | undefined) ?? EMPTY;
  const {entrants, environments, eventsPerMessage, basePath, repoUrl} = data;
  const group = displayedGroup(data.rows, data.attempts, entrants, environments);
  return {
    rows: data.rows.filter((r) => r.group === group),
    attempts: data.attempts.filter((a) => a.group === group),
    entrants,
    environments,
    eventsPerMessage,
    basePath,
    repoUrl,
  };
}
