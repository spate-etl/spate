const assert = require('node:assert/strict');
const {test} = require('node:test');

const plugin = require('./index.js');

const post = (day, name, {tag = 'engineering', unlisted = false} = {}) => ({
  metadata: {
    title: name,
    permalink: `/blog/${name}`,
    source: `@site/blog/${day}-${name}.md`,
    date: new Date(`${day}T00:00:00Z`),
    tags: [{label: tag}],
    unlisted,
  },
});
const POSTS = [
  post('2026-10-14', 'old'),
  post('2026-11-19', 'b'),
  post('2026-11-19', 'a'),
  post('2026-12-14', 'release', {tag: 'release'}),
  post('2026-12-15', 'hidden', {unlisted: true}),
  post('2026-12-13', 'new'),
];

async function published(posts) {
  let data;
  await plugin().allContentLoaded({
    allContent: {'docusaurus-plugin-content-blog': {default: {blogPosts: posts}}},
    actions: {setGlobalData: (d) => (data = d)},
  });
  return data;
}

test('the three newest engineering posts are published, and one day goes by file name', async () => {
  const want = [
    {title: 'new', permalink: '/blog/new', date: '2026-12-13'},
    {title: 'a', permalink: '/blog/a', date: '2026-11-19'},
    {title: 'b', permalink: '/blog/b', date: '2026-11-19'},
  ];
  assert.deepEqual(await published(POSTS), {posts: want});
  assert.deepEqual(await published([...POSTS].reverse()), {posts: want});
});

test('a blog with too few of them fails the build', async () => {
  await assert.rejects(published(POSTS.slice(0, 2)), /2 posts tagged engineering/);
});
