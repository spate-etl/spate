import type {Role} from '../../data/connectors.ts';

/** The roles in the order the site lists them, and what each is for. */
export const GROUPS: {role: Role; id: string; title: string; lead: string}[] = [
  {role: 'source', id: 'sources', title: 'Sources', lead: 'Where records come from.'},
  {role: 'sink', id: 'sinks', title: 'Sinks', lead: 'Where records are written.'},
  {role: 'work queue', id: 'work-queues', title: 'Work queues', lead: 'Hand files to workers, for the S3 source. The docs call them feeds.'},
  {role: 'format', id: 'formats', title: 'Formats', lead: 'How records are decoded and encoded.'},
];
