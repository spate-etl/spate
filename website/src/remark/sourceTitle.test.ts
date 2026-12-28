import assert from 'node:assert/strict';
import {test} from 'node:test';

import {withSourceTitle} from './sourceTitle.ts';

test('a fence is named after its source', () => {
  const names = {
    'crates/spate/examples/memory_pipeline.rs': 'memory_pipeline.rs',
    'crates/spate-kafka/src/source.rs': 'spate-kafka/src/source.rs',
    'examples/docker/Dockerfile': 'examples/docker/Dockerfile',
  };
  for (const [file, title] of Object.entries(names)) {
    assert.deepEqual(withSourceTitle([['showLineNumbers', null]], file), [['showLineNumbers', null], ['title', title]]);
  }
});

test('a title the author wrote stays', () => {
  const written: [string, string | null][] = [['title', 'memory_pipeline.rs · excerpt']];
  assert.deepEqual(withSourceTitle(written, 'crates/spate/examples/memory_pipeline.rs'), written);
});
