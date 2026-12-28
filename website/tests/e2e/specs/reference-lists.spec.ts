import {expect, test} from '../fixtures';
import {gotoRoute} from '../helpers/navigate';
import {REFLOW, VIEWPORTS} from '../helpers/routes';

test.use({colorMode: 'light', viewport: VIEWPORTS.desktop});

test('an option states its type and default on one line and its description below at full width', async ({page, colorMode}) => {
  await gotoRoute(page, 'kafkaSink', colorMode);
  const list = page.locator('dl.reference-list').first();
  const entry = list.locator('> div').filter({has: page.locator('dt code', {hasText: /^delivery_timeout$/})});
  await expect(entry.locator('dt')).toHaveText('delivery_timeout duration, default 30s');
  await expect(entry.locator('dd')).toContainText('How long the sink waits for the brokers to confirm a message');

  const box = async (selector: string) => (await entry.locator(selector).boundingBox())!;
  const [name, facts, description] = [await box('.reference-list__name'), await box('.reference-list__facts'), await box('dd')];
  expect(facts.x).toBeGreaterThanOrEqual(name.x + name.width);
  expect(facts.y).toBeLessThan(name.y + name.height);
  expect(description.y).toBeGreaterThanOrEqual(name.y + name.height);
  expect(description.width).toBe((await list.boundingBox())!.width);
});

test('each code block is named after the file it comes from', async ({page, colorMode}) => {
  await gotoRoute(page, 'assembling', colorMode);
  await expect(page.locator('[class*="codeBlockTitle"]')).toHaveText([
    'kafka_avro_to_clickhouse.rs',
    'kafka_avro_to_clickhouse.rs',
    'kafka_avro_to_clickhouse.rs',
    'memory_pipeline.rs',
    'memory_pipeline.rs',
  ]);
});

test('the copy button of a named code block shows without a hover, clear of the name and the code', async ({page, colorMode}) => {
  await gotoRoute(page, 'shutdown', colorMode);
  const block = page.locator('.theme-code-block', {has: page.locator('[class*="codeBlockTitle"]')}).first();
  await expect(block.locator('[class*="codeBlockTitle"]')).toHaveText('storefront_pipeline.rs');
  const copy = block.getByRole('button', {name: 'Copy code to clipboard'});
  await expect(copy).toHaveCSS('opacity', '1');

  const button = (await copy.boundingBox())!;
  const code = (await block.locator('pre code').boundingBox())!;
  expect(button.y + button.height).toBeLessThanOrEqual(code.y);
});

test('a long metric name at 320px stays inline and wraps only after an underscore', async ({page, colorMode}) => {
  await page.setViewportSize(REFLOW);
  await gotoRoute(page, 'kafkaFeed', colorMode);
  const entry = page.locator('dl.reference-list > div', {hasText: 'spate_kafka_feed_rx_responses_total'}).first();
  await expect(entry.locator('dd')).toHaveText('Responses received from brokers.');
  await expect(page.locator('dl.reference-list pre')).toHaveCount(0);

  // Each run of text between two break points sits on one line. The name is at
  // least 60px wider than its column, in the site's font and in a fallback.
  const lines = await entry.locator('dt code').first().evaluate((name) => {
    const runs = Array.from(name.childNodes).filter((node) => node.nodeType === Node.TEXT_NODE);
    return runs.map((run) => {
      const range = document.createRange();
      range.selectNodeContents(run);
      return Array.from(range.getClientRects()).map((rect) => Math.round(rect.top));
    });
  });
  expect(lines.every((tops) => tops.length === 1)).toBe(true);
  expect(new Set(lines.flat()).size).toBe(2);
});
