import assert from 'node:assert/strict';
import {test} from 'node:test';

import referenceLists from './referenceLists.ts';

type Node = {type: string; value?: string; name?: string; url?: string; children?: Node[]; position?: object};

const text = (value: string): Node => ({type: 'text', value});
const code = (value: string): Node => ({type: 'inlineCode', value});
const row = (...cells: Node[][]): Node => ({
  type: 'tableRow',
  children: cells.map((children) => ({type: 'tableCell', children})),
  position: {start: {line: 7}},
});
const table = (header: string, ...rows: Node[]): Node => ({
  type: 'table',
  children: [row(...header.split('|').map((h) => [text(h)])), ...rows],
});

/** The tree as markup, so a test reads the entry a page shows. */
function show(node: Node): string {
  if (node.type === 'text') return node.value!;
  if (node.type === 'inlineCode') return `\`${node.value}\``;
  const inner = (node.children ?? []).map(show).join('');
  return `<${node.name ?? node.type}>${inner}</${node.name ?? node.type}>`;
}

function render(...children: Node[]): string {
  const tree = {type: 'root', children};
  referenceLists()(tree, {path: 'page.mdx'});
  return tree.children.map(show).join('');
}

const OPTIONS = 'Key|Type|Default|Description';
const METRICS = 'Metric|Type|Extra labels|Description';

const entry = (name: string, facts: string, description: string) =>
  `<dl><div><dt><span>\`${name}\`</span>${facts && ` <span>${facts}</span>`}</dt><dd>${description}</dd></div></dl>`;

test('an option states its type and its default', () => {
  const option = (type: string, fallback: Node[]) =>
    render(table(OPTIONS, row([code('k')], [text(type)], fallback, [text('What it does.')])));
  assert.equal(option('duration', [code('30s')]), entry('k', 'duration, default `30s`', 'What it does.'));
  assert.equal(option('string', [code('none')]), entry('k', 'string, default `none`', 'What it does.'));
  assert.equal(option('string', [code('required')]), entry('k', 'string, required', 'What it does.'));
  assert.equal(option('literal', [text('—')]), entry('k', 'literal', 'What it does.'));
});

test('a metric states its type and its labels', () => {
  const metric = (type: string, labels: Node[]) =>
    render(table(METRICS, row([code('m')], [text(type)], labels, [text('Counts.')])));
  assert.equal(metric('gauge', [code('shard'), text(', '), code('replica')]), entry('m', 'gauge, labels `shard`, `replica`', 'Counts.'));
  assert.equal(metric('counter', []), entry('m', 'counter', 'Counts.'));
  assert.equal(metric('—', []), entry('m', '', 'Counts.'));
  assert.equal(metric('—', [code('shard')]), entry('m', 'labels `shard`', 'Counts.'));
  // A label may be called what a missing default is called.
  assert.equal(metric('gauge', [code('required')]), entry('m', 'gauge, labels `required`', 'Counts.'));
});

test('a metric that mirrors another says which', () => {
  const link = {type: 'link', url: 'x', children: [code('other')]};
  assert.equal(
    render(table('Metric|Type|Extra labels|As', row([code('m')], [text('counter')], [], [link]))),
    entry('m', 'counter', 'Same as <link>`other`</link>'),
  );
});

test('a long name can wrap after an underscore', () => {
  const link = {type: 'link', url: 'x', children: [code('b_total')]};
  assert.equal(
    render(table('Metric|Type|Extra labels|As', row([code('a__bytes_total')], [text('counter')], [], [link]))),
    '<dl><div><dt><span><code>a__<wbr></wbr>bytes_<wbr></wbr>total</code></span> <span>counter</span></dt>' +
      '<dd>Same as <link><code>b_<wbr></wbr>total</code></link></dd></div></dl>',
  );
});

test('a table inside another element becomes a list', () => {
  const nested = {type: 'mdxJsxFlowElement', name: 'details', children: [table(METRICS, row([code('m')], [text('gauge')], [], [text('x')]))]};
  assert.equal(render(nested), `<details>${entry('m', 'gauge', 'x')}</details>`);
});

test('any other table keeps its columns', () => {
  for (const header of ['Metric|Labels|Description', 'Key|Type|Default|Notes']) {
    const cells = header.split('|').map((h) => [text(h)]);
    assert.match(render(table(header, row(...cells))), /^<table>/);
  }
});

test('a row of the wrong length fails the build and is named', () => {
  const cell = [text('x')];
  assert.throws(() => render(table(OPTIONS, row(cell, cell, cell))), /page\.mdx:7: this row has 3 cells/);
  assert.throws(() => render(table(OPTIONS, row(cell, cell, cell, cell, cell))), /page\.mdx:7: this row has 5 cells/);
});
