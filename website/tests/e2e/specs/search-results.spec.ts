import type {Page} from '@playwright/test';

import {expect, test} from '../fixtures';
import {ratio} from '../helpers/contrast';
import {gotoRoute} from '../helpers/navigate';
import {VIEWPORTS} from '../helpers/routes';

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

for (const colorMode of ['light', 'dark'] as const) {
  test.describe(`search results: ${colorMode}`, () => {
    test.use({colorMode, viewport: VIEWPORTS.desktop});

    // Regression for #3094. axe leaves a result undecided when its text is cut
    // short, so this measures the colours.
    test('every result is readable, the selected one included', async ({page}) => {
      await gotoRoute(page, 'kafkaSource', colorMode);
      const input = page.locator('.navbar__search-input');
      await input.focus();
      // The plugin empties the box on hydration, and sets this role once its index has loaded.
      await expect(input).toHaveRole('combobox', {timeout: INDEX_TIMEOUT});
      await input.fill('offset');
      await expect(page.locator('.navbar__search [class*="cursor_"]')).toHaveCount(1);
      await expect(page.getByRole('link', {name: 'See all results'})).toBeVisible();

      const text = await resultText(page);
      expect(text.filter(({selected}) => selected)).not.toEqual([]);
      expect(text.filter(({selected}) => !selected)).not.toEqual([]);
      expect(text.filter(({colour, ground}) => ratio(colour, ground) < FLOOR)).toEqual([]);
    });
  });
}
