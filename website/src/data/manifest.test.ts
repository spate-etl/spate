// `./manifest.ts` is imported with its extension because `node --test` strips
// types but does not resolve the bundler's extensionless imports. The parser is
// the entry point under test because `readManifest` reaches the file through
// `__dirname`, which an ES module scope does not have.

import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import {test} from 'node:test';
import {fileURLToPath} from 'node:url';

import {parseManifest, releaseDate} from './manifest.ts';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const MANIFEST = fs.readFileSync(path.resolve(HERE, '..', '..', '..', 'Cargo.toml'), 'utf8');

/** The site renders these values as prose, so a pattern the manifest stops matching must not yield a string. */
test('the workspace manifest yields an X.Y MSRV, a four-digit edition and an X.Y.Z version', () => {
  const {msrv, edition, version} = parseManifest(MANIFEST);
  assert.match(msrv, /^\d+\.\d+$/);
  assert.match(edition, /^\d{4}$/);
  assert.match(version, /^\d+\.\d+\.\d+$/);
});

/** `.github/actions/setup-rust` reads the MSRV with the same anchored pattern and fails the same way. */
test('a key declared other than once is rejected', () => {
  assert.throws(() => parseManifest(`${MANIFEST}rust-version = "1.99"\n`), /rust-version 2 times/);
  assert.throws(() => parseManifest('edition = "2024"\n'), /rust-version 0 times/);
  assert.throws(() => parseManifest('rust-version = "1.96"\n'), /edition 0 times/);
});

test('a release takes its date from its own changelog heading, and one without a date is rejected', () => {
  const log = '# Changelog\n\n## [Unreleased]\n\n## [0.6.0] — 2026-12-14\n\n## [0.5.0] — 2026-11-20\n\n## [0.4.0]\n';
  assert.equal(releaseDate(log, '0.5.0'), '2026-11-20');
  assert.throws(() => releaseDate(log, '0.4.0'), /no dated heading for 0\.4\.0/);
  assert.throws(() => releaseDate(log, '0.7.0'), /no dated heading for 0\.7\.0/);
});
