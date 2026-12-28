import fs from 'node:fs';
import path from 'node:path';

/**
 * The value a workspace manifest key declares. Member crates inherit it, so the
 * workspace manifest holds the only declaration.
 */
function declaration(text: string, key: string): string {
  const found = [...text.matchAll(new RegExp(`^${key} = "(.*)"$`, 'gm'))];
  if (found.length !== 1) {
    throw new Error(`the workspace manifest declares ${key} ${found.length} times, expected 1`);
  }
  return found[0][1];
}

export type Manifest = {msrv: string; edition: string; version: string};

/** The MSRV, edition and release a workspace manifest declares. */
export function parseManifest(text: string): Manifest {
  return {
    msrv: declaration(text, 'rust-version'),
    edition: declaration(text, 'edition'),
    version: declaration(text, 'version'),
  };
}

/** The day `version` came out, as the changelog's heading for it gives it: YYYY-MM-DD. */
export function releaseDate(changelog: string, version: string): string {
  const heading = changelog.split('\n').find((line) => line.startsWith(`## [${version}]`));
  const day = heading?.match(/ (\d{4}-\d{2}-\d{2})$/)?.[1];
  if (!day) throw new Error(`CHANGELOG.md has no dated heading for ${version}`);
  return day;
}

/** What the workspace's Cargo.toml declares, and when that release came out. */
export function readManifest(): Manifest & {released: string} {
  const read = (name: string) => fs.readFileSync(path.resolve(__dirname, '..', '..', '..', name), 'utf8');
  const manifest = parseManifest(read('Cargo.toml'));
  return {...manifest, released: releaseDate(read('CHANGELOG.md'), manifest.version)};
}
