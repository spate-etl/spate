import path from 'node:path';

type MetaPair = [string, string | null];

/**
 * What a fence rendered from `file` is called. An example goes by its file
 * name. Many crates have a `config.rs`, so any other file under `crates/` goes
 * by its path below it, and a file elsewhere by its repository path. A `repo:`
 * link is labelled the same way.
 */
function sourceTitle(file: string): string {
  return file.startsWith('crates/spate/examples/') ? path.posix.basename(file) : file.replace(/^crates\//, '');
}

/** Adds the source's name to a fence's meta. A title the author wrote stays. */
export function withSourceTitle(pairs: MetaPair[], file: string): MetaPair[] {
  return pairs.some(([key]) => key === 'title') ? pairs : [...pairs, ['title', sourceTitle(file)]];
}
