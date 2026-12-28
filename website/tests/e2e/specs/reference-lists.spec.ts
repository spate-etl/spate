import {expect, test} from '../fixtures';
import {gotoRoute} from '../helpers/navigate';
import {VIEWPORTS} from '../helpers/routes';

test.use({colorMode: 'light', viewport: VIEWPORTS.desktop});

test('an option states its type and default on one line and its description below at full width', async ({page, colorMode}) => {
  await gotoRoute(page, 'kafkaSink', colorMode);
  const list = page.locator('dl.reference-list').first();
  const entry = list.locator('> div').filter({has: page.locator('dt code', {hasText: /^delivery_timeout$/})});
  await expect(entry.locator('dt')).toHaveText('delivery_timeout duration, default 30s');
  await expect(entry.locator('dd')).toContainText('the bound on how long a batch write awaits');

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
