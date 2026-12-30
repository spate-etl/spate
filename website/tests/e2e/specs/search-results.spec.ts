import type {Page} from '@playwright/test';

import {expect, test} from '../fixtures';
import {ratio} from '../helpers/contrast';
import {gotoRoute} from '../helpers/navigate';
import {VIEWPORTS} from '../helpers/routes';
import {setBrowserText} from '../helpers/text';

/** WCAG 2.2 SC 1.4.3, text contrast. */
const FLOOR = 4.5;

/** Catches a hang while the search index loads, which is several megabytes. */
const INDEX_TIMEOUT = 20_000;

/** Each piece of text in the open results, with its colour and the ground painted behind it. */
async function resultText(page: Page) {
  return page.locator('.navbar__search [class*="dropdownMenu_"]').evaluate((menu) =>
    Array.from(menu.querySelectorAll('span, mark, a'))
      .filter((el) => Array.from(el.childNodes).some((node) => node.nodeType === Node.TEXT_NODE && node.textContent!.trim()))
      .map((el) => {
        let ground: Element = el;
        while (getComputedStyle(ground).backgroundColor === 'rgba(0, 0, 0, 0)') ground = ground.parentElement!;
        return {
          text: el.textContent!,
          selected: el.closest('[class*="cursor_"]') !== null,
          colour: getComputedStyle(el).color,
          ground: getComputedStyle(ground).backgroundColor,
        };
      }),
  );
}

/** Searches from the header and waits for the results. */
async function openResults(page: Page) {
  const input = page.locator('.navbar__search-input');
  await input.focus();
  // The plugin empties the box on hydration, and sets this role once its index has loaded.
  await expect(input).toHaveRole('combobox', {timeout: INDEX_TIMEOUT});
  await input.fill('offset');
  await expect(page.locator('.navbar__search [class*="cursor_"]')).toHaveCount(1);
  await expect(page.getByRole('link', {name: 'See all results'})).toBeVisible();
}

/** How far the open results pass each side of the window, in pixels. */
async function cutOff(page: Page) {
  const {x, width} = (await page.locator('.navbar__search [class*="dropdownMenu_"]').boundingBox())!;
  return {left: Math.max(0, -x), right: Math.max(0, x + width - page.viewportSize()!.width)};
}

for (const colorMode of ['light', 'dark'] as const) {
  test.describe(`search results: ${colorMode}`, () => {
    test.use({colorMode, viewport: VIEWPORTS.desktop});

    // Regression for #3094. axe leaves a result undecided when its text is cut
    // short, so this measures the colours.
    test('every result is readable, the selected one included', async ({page}) => {
      await gotoRoute(page, 'kafkaSource', colorMode);
      await openResults(page);

      const text = await resultText(page);
      expect(text.filter(({selected}) => selected)).not.toEqual([]);
      expect(text.filter(({selected}) => !selected)).not.toEqual([]);
      expect(text.filter(({colour, ground}) => ratio(colour, ground) < FLOOR)).toEqual([]);
    });
  });
}

// Regression for #3098. The plugin makes the results wider from 577px.
test.describe('search results: position', () => {
  test.use({colorMode: 'light'});

  for (const {width, text} of [
    {width: 320, text: 16},
    {width: 390, text: 16},
    {width: 577, text: 16},
    {width: 640, text: 16},
    {width: 360, text: 24},
    {width: 390, text: 32},
    {width: 577, text: 32},
  ]) {
    test(`the results are on screen at ${width}px with ${text}px text`, async ({page, colorMode}) => {
      await page.setViewportSize({width, height: 844});
      await gotoRoute(page, 'kafkaSource', colorMode);
      if (text !== 16) await setBrowserText(page, text);
      await openResults(page);
      await expect.poll(() => cutOff(page)).toEqual({left: 0, right: 0});
    });
  }

  test('the results line up with the search box at 997px, where there is no Menu button', async ({page, colorMode}) => {
    await page.setViewportSize({width: 997, height: 844});
    await gotoRoute(page, 'kafkaSource', colorMode);
    await openResults(page);
    const right = async (selector: string) => {
      const {x, width} = (await page.locator(selector).boundingBox())!;
      return x + width;
    };
    const box = await right('.navbar__search-input');
    expect(await right('.navbar__search [class*="dropdownMenu_"]')).toBeCloseTo(box, 0);
    expect(await cutOff(page)).toEqual({left: 0, right: 0});
  });
});
