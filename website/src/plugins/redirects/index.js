// Writes `_redirects`, the file the host reads to answer a moved page's old
// address with a 301. The addresses are in `redirects.js`.
//
// The host applies a rule before it looks for a page, so a wrong rule can hide
// one, and a browser can keep a 301 for good. `postBuild` therefore checks each
// address against the pages the build wrote and fails on a problem.

const fs = require('node:fs');
const path = require('node:path');

const data = require('./redirects.js');

const ADDRESS = /^(\/[A-Za-z0-9_.-]+)+$/;

/** Each reason the data does not fit `pages`, the addresses the build wrote. */
function problems({moved, directories}, pages) {
  const found = [];
  const isPage = new Set(pages);
  const froms = new Set();
  for (const {from, to} of [...moved, ...directories]) {
    for (const address of [from, to]) {
      if (!ADDRESS.test(address)) found.push(`${address}: is not an address such as /docs/page`);
    }
    if (froms.has(from)) found.push(`${from}: is redirected twice`);
    froms.add(from);
    if (isPage.has(from)) found.push(`${from}: is a page, and the redirect would hide it`);
    if (!isPage.has(to)) found.push(`${from}: redirects to ${to}, which is not a page`);
  }
  for (const {from, to, pages: held} of directories) {
    for (const page of pages) {
      if (page.startsWith(`${from}/`)) found.push(`${page}: is a page, and the redirect from ${from}/* would hide it`);
    }
    for (const page of held) {
      if (!isPage.has(`${to}/${page}`) && !froms.has(`${from}/${page}`) && !froms.has(`${to}/${page}`)) {
        found.push(`${from}/${page}: redirects to ${to}/${page}, which is not a page`);
      }
    }
  }
  return found;
}

/** The host's file. It takes the first rule that matches, so a directory's pattern comes last. */
function render({moved, directories}) {
  // A rule without a pattern does not match the address with a trailing slash.
  const exact = [...moved, ...directories].flatMap(({from, to}) => [`${from} ${to} 301`, `${from}/ ${to} 301`]);
  const patterns = directories.map(({from, to}) => `${from}/* ${to}/:splat 301`);
  return [...exact, ...patterns, ''].join('\n');
}

module.exports = function redirects() {
  return {
    name: 'redirects',

    async postBuild({outDir, routesPaths}) {
      const found = problems(data, routesPaths);
      if (found.length > 0) {
        throw new Error(`src/plugins/redirects/redirects.js:\n  ${found.join('\n  ')}`);
      }
      fs.writeFileSync(path.join(outDir, '_redirects'), render(data));
    },
  };
};
module.exports.problems = problems;
module.exports.render = render;
