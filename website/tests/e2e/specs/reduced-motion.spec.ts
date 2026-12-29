import type {Page} from '@playwright/test';

import {expect, test} from '../fixtures';
import {gotoRoute} from '../helpers/navigate';

/** Every element and pseudo-element with a computed `transition-duration` above zero. */
function transitioning(page: Page): Promise<string[]> {
  return page.evaluate(() =>
    Array.from(document.querySelectorAll('*')).flatMap((el) =>
      ['', '::before', '::after']
        .filter((pseudo) =>
          getComputedStyle(el, pseudo || null)
            .transitionDuration.split(',')
            .some((duration) => Number.parseFloat(duration) > 0),
        )
        .map((pseudo) => `${el.tagName.toLowerCase()}.${el.getAttribute('class') ?? ''}${pseudo}`),
    ),
  );
}

// Regression for #3081: a duration on every element made the phone menu's links
// inherit `visibility` through a transition, after the menu itself was visible.
for (const route of ['home', 'benchmarks', 'deliveryGuarantees'] as const) {
  test(`${route} has no transition under reduced motion`, async ({page, colorMode}) => {
    await gotoRoute(page, route, colorMode);
    expect(await transitioning(page)).toEqual([]);
  });
}

// nprogress adds these elements only while a page loads, and writes their
// transitions inline.
test('the page-load bar has no transition under reduced motion', async ({page, colorMode}) => {
  await gotoRoute(page, 'home', colorMode);
  const durations = await page.evaluate(() => {
    document.body.insertAdjacentHTML(
      'beforeend',
      '<div id="nprogress" style="transition: all 200ms linear"><div class="bar" style="transition: all 200ms ease"></div></div>',
    );
    return ['#nprogress', '#nprogress .bar'].map((sel) => getComputedStyle(document.querySelector(sel)!).transitionDuration);
  });
  expect(durations).toEqual(['0s', '0s']);
});
