// Prints what the benchmarks page says about the results, so the log of a build shows it.
import {createRequire} from 'node:module';
import {fileURLToPath} from 'node:url';

import {pageClaims} from '../src/components/benchmarks/claims.ts';
import {displayedGroup} from '../src/components/benchmarks/select.ts';

const benchData = createRequire(import.meta.url)('../src/plugins/benchData/index.js');
const siteDir = fileURLToPath(new URL('..', import.meta.url));
const {rows, attempts, entrants, environments} = await benchData({siteDir, baseUrl: '/'}).loadContent();
const group = displayedGroup(rows, attempts, entrants, environments);
const shown = (x) => x.group === group;

console.log(`The benchmarks page shows ${group}`);
for (const [name, text] of Object.entries(pageClaims(rows.filter(shown), attempts.filter(shown), entrants))) {
  console.log(`  ${name}: ${[text].flat().join(' ') || '(nothing)'}`);
}
for (const e of entrants) {
  for (const x of e.explanations ?? []) {
    const used = rows.some((r) => shown(r) && r.entrant === e.entrant.id && r.explanations.some((y) => y.text === x.text));
    if (!used) console.log(`  not shown, no result matches it: ${e.entrant.name}, ${x.about}, ${x.version}`);
  }
}
