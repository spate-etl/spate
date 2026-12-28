// Publishes the newest engineering posts as global data, for the homepage.

const PLUGIN = 'recent-posts';
const TAG = 'engineering';
const COUNT = 3;

/** The newest listed posts with the tag. Posts from one day go by file name, so every build agrees. */
function recentPosts(posts) {
  return posts
    .map((p) => p.metadata)
    .filter((m) => !m.unlisted && m.tags.some((t) => t.label === TAG))
    .sort((a, b) => b.date.getTime() - a.date.getTime() || (a.source < b.source ? -1 : 1))
    .slice(0, COUNT)
    .map((m) => ({title: m.title, permalink: m.permalink, date: m.date.toISOString().slice(0, 10)}));
}

module.exports = function recentPostsPlugin() {
  return {
    name: PLUGIN,
    async allContentLoaded({allContent, actions}) {
      const posts = recentPosts(allContent['docusaurus-plugin-content-blog'].default.blogPosts);
      if (posts.length < COUNT) throw new Error(`the blog has ${posts.length} posts tagged ${TAG}, and the homepage lists ${COUNT}`);
      actions.setGlobalData({posts});
    },
  };
};
module.exports.recentPosts = recentPosts;
