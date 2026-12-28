const assert = require('node:assert/strict');
const {test} = require('node:test');

const {problems, render} = require('./index.js');

const PAGES = ['/docs/new', '/docs/new/a', '/docs/new/c', '/docs/other'];
const DATA = {
  moved: [
    {from: '/docs/old/b', to: '/docs/other'},
    {from: '/docs/new/d', to: '/docs/new/c'},
  ],
  directories: [{from: '/docs/old', to: '/docs/new', pages: ['a', 'b', 'd']}],
};

const withMoved = (...entries) => ({moved: entries, directories: []});

test('a set that reaches a page from every address has no problem', () => {
  assert.deepEqual(problems(DATA, PAGES), []);
});

test('the file holds both forms of each address, and patterns last', () => {
  assert.equal(
    render(DATA),
    [
      '/docs/old/b /docs/other 301',
      '/docs/old/b/ /docs/other 301',
      '/docs/new/d /docs/new/c 301',
      '/docs/new/d/ /docs/new/c 301',
      '/docs/old /docs/new 301',
      '/docs/old/ /docs/new 301',
      '/docs/old/* /docs/new/:splat 301',
      '',
    ].join('\n'),
  );
});

test('a target that is not a page is a problem', () => {
  assert.deepEqual(problems(withMoved({from: '/docs/x', to: '/docs/gone'}), PAGES), [
    '/docs/x: redirects to /docs/gone, which is not a page',
  ]);
});

test('a redirect from a page is a problem', () => {
  assert.deepEqual(problems(withMoved({from: '/docs/new/a', to: '/docs/other'}), PAGES), [
    '/docs/new/a: is a page, and the redirect would hide it',
  ]);
});

test('an address redirected twice is a problem', () => {
  const entry = {from: '/docs/x', to: '/docs/other'};
  assert.deepEqual(problems(withMoved(entry, entry), PAGES), ['/docs/x: is redirected twice']);
});

test('an address the host would misread is a problem', () => {
  for (const from of ['/docs/x/', 'docs/x', '/docs/x y', '/docs/*']) {
    assert.deepEqual(problems(withMoved({from, to: '/docs/other'}), PAGES), [
      `${from}: is not an address such as /docs/page`,
    ]);
  }
});

test('a pattern over a page is a problem', () => {
  assert.deepEqual(problems(DATA, [...PAGES, '/docs/old/kept']), [
    '/docs/old/kept: is a page, and the redirect from /docs/old/* would hide it',
  ]);
});

test('a page of a moved directory with nowhere to go is a problem', () => {
  const directories = [{from: '/docs/old', to: '/docs/new', pages: ['a', 'gone']}];
  assert.deepEqual(problems({moved: [], directories}, PAGES), [
    '/docs/old/gone: redirects to /docs/new/gone, which is not a page',
  ]);
});
