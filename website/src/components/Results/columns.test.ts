// The entrant ids here are fictional, because `neutrality.test.js` scans this file too.
import assert from 'node:assert/strict';
import {test} from 'node:test';

import {CATALOGUE, PRIMARY_COLUMN, specOf} from './columns.ts';
import {isRanked, limitedBy, unrankedBecause} from './data.ts';

test('throughput per core ranks the arms', () => {
  assert.equal(PRIMARY_COLUMN, 'rows_per_s_per_core');
});

test('an unknown metric gets a tidied label and no invented gloss', () => {
  const spec = specOf('gc_pause_p42_us');
  assert.equal(spec.label, 'Gc pause p42');
  assert.equal(spec.gloss, '');
  assert.ok(!CATALOGUE.includes(spec));
});

const arm = (status: string, approach: string) => ({status, approach}) as Parameters<typeof isRanked>[0];

test('rule 3: a run that the infrastructure slowed is ranked, and a stripped one never is', () => {
  for (const [status, approach, why] of [
    ['ok', 'realistic', ''],
    ['infra_bound', 'realistic', ''],
    ['ok', 'stripped', 'stripped'],
    ['infra_bound', 'stripped', 'stripped'],
    ['ok', 'undeclared', 'undeclared'],
    ['a_newer_status', 'realistic', 'a newer status'],
  ]) {
    assert.equal(unrankedBecause(arm(status, approach)), why, `${status} ${approach}`);
    assert.equal(isRanked(arm(status, approach)), why === '');
  }
});

test('a limited run names what slowed it', () => {
  const by = (status: string, flags: string[]) => limitedBy({status, flags});
  assert.equal(by('infra_bound', ['reused_infra', 'clickhouse_inserts_delayed']), 'ClickHouse');
  assert.equal(by('infra_bound', ['reused_infra']), 'The test machine');
  assert.equal(by('ok', ['clickhouse_inserts_delayed']), null);
});
