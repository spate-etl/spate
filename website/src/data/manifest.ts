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

/** What the workspace's Cargo.toml declares. */
export function readManifest(): Manifest {
  const file = path.resolve(__dirname, '..', '..', '..', 'Cargo.toml');
  return parseManifest(fs.readFileSync(file, 'utf8'));
}
