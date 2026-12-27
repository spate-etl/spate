const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const {test} = require('node:test');

const FALLBACK = {version: '0.0.1'};

/** A site directory holding only the committed version. */
function siteDir() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'social-proof-'));
  fs.mkdirSync(path.join(dir, 'src', 'data'), {recursive: true});
  fs.writeFileSync(path.join(dir, 'src', 'data', 'social-proof.json'), JSON.stringify(FALLBACK));
  return dir;
}

const json = (body) => ({ok: true, json: async () => body});

test('the live version is published, and crates.io is the only source asked', async () => {
  const asked = [];
  const fetchImpl = async (url) => {
    asked.push(url);
    return json({crate: {max_stable_version: '0.2.0'}});
  };
  const plugin = require('./index.js')({siteDir: siteDir()}, {fetchImpl});
  delete process.env.SPATE_SITE_OFFLINE;
  const content = await plugin.loadContent();
  assert.deepEqual(asked, ['https://crates.io/api/v1/crates/spate']);
  assert.equal(content.source, 'live');
  assert.equal(content.version, '0.2.0');
});

test('a failing source falls back to the committed version', async () => {
  const fetchImpl = async () => ({ok: false, status: 403, json: async () => ({})});
  const plugin = require('./index.js')({siteDir: siteDir()}, {fetchImpl});
  delete process.env.SPATE_SITE_OFFLINE;
  const content = await plugin.loadContent();
  assert.equal(content.source, 'fallback');
  assert.equal(content.version, FALLBACK.version);
});

test('SPATE_SITE_OFFLINE skips the fetch', async () => {
  let called = false;
  const fetchImpl = async () => {
    called = true;
    return json({});
  };
  const plugin = require('./index.js')({siteDir: siteDir()}, {fetchImpl});
  process.env.SPATE_SITE_OFFLINE = '1';
  try {
    const content = await plugin.loadContent();
    assert.equal(content.source, 'fallback');
    assert.equal(called, false);
  } finally {
    delete process.env.SPATE_SITE_OFFLINE;
  }
});
