import {test, type Page} from '@playwright/test';

import {expect} from '../fixtures';

/**
 * Sets the text size a reader chooses in the browser's settings, 16px by
 * default. A `rem` in a media query follows this setting and ignores a root
 * size that a stylesheet sets. Only Chromium has a call for it, so the test is
 * skipped on the other engines.
 *
 * Checks that the root takes the size, because a layout test on a root that
 * ignores the setting would pass without testing large text.
 */
export async function setBrowserText(page: Page, px: number): Promise<void> {
  test.skip(page.context().browser()?.browserType().name() !== 'chromium', 'only Chromium can set the browser text size');
  const session = await page.context().newCDPSession(page);
  await session.send('Page.enable');
  await session.send('Page.setFontSizes', {fontSizes: {standard: px, fixed: px}});
  await expect(page.locator('html')).toHaveCSS('font-size', `${px}px`);
}
