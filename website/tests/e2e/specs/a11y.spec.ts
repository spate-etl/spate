import {expect, test} from '../fixtures';
import type {ColorMode} from '../fixtures';
import {expectNoAxeViolations} from '../helpers/axe';
import {gotoRoute} from '../helpers/navigate';
import {VIEWPORTS} from '../helpers/routes';
import {searchHeader} from '../helpers/search';

const MODES: ColorMode[] = ['light', 'dark'];

for (const colorMode of MODES) {
  test.describe(`color mode: ${colorMode}`, () => {
    test.use({colorMode, viewport: VIEWPORTS.desktop});

    test('home page has no WCAG violations', async ({page}, testInfo) => {
      await gotoRoute(page, 'home', colorMode);
      await expectNoAxeViolations(page, testInfo);
    });

    test('brand page has no WCAG violations', async ({page}, testInfo) => {
      await gotoRoute(page, 'brand', colorMode);
      await expectNoAxeViolations(page, testInfo);
    });

    test('privacy page has no WCAG violations', async ({page}, testInfo) => {
      await gotoRoute(page, 'privacy', colorMode);
      await expectNoAxeViolations(page, testInfo);
    });

    test('quickstart page has no WCAG violations', async ({page}, testInfo) => {
      await gotoRoute(page, 'quickstart', colorMode);
      await expectNoAxeViolations(page, testInfo);
    });

    // Regression for #1660: linked code in a warning callout once fell under
    // 4.5:1 in dark mode. No page holds one, so the test adds it.
    test('linked code in a warning has no WCAG violations', async ({page}, testInfo) => {
      await gotoRoute(page, 'instrumenting', colorMode);
      await page.locator('.theme-admonition-warning p').last().evaluate((paragraph) => {
        paragraph.insertAdjacentHTML('beforeend', ' <a href="/"><code>rdkafka_conf.c</code></a>');
      });
      await expectNoAxeViolations(page, testInfo);
    });

    for (const route of ['deliveryGuarantees', 'benchmarks', 'blog'] as const) {
      test(`${route} page has no WCAG violations`, async ({page}, testInfo) => {
        await gotoRoute(page, route, colorMode);
        await expectNoAxeViolations(page, testInfo);
      });
    }

    for (const route of ['kafkaSource', 'metrics', 'kafkaFeed', 'shutdown'] as const) {
      test(`${route} page has no WCAG violations`, async ({page}, testInfo) => {
        await gotoRoute(page, route, colorMode);
        await expectNoAxeViolations(page, testInfo);
      });
    }
  });
}

/** Sweeps a docs page at phone width, where the Menu button and the "On this page" bar appear. */
for (const colorMode of MODES) {
  test.describe(`phone, color mode: ${colorMode}`, () => {
    test.use({colorMode, viewport: VIEWPORTS.phone});

    test('a docs page has no WCAG violations', async ({page}, testInfo) => {
      await gotoRoute(page, 'deliveryGuarantees', colorMode);
      await expectNoAxeViolations(page, testInfo);
    });

    // Regression for #396: a table wider than its column scrolls in a frame
    // the keyboard can reach. No cell of this table holds a link. axe passes a
    // frame that holds one whatever its `tabindex`. The wait is for
    // `MarkdownTable` to measure, which it does after hydration.
    test('an overflowing table has no WCAG violations', async ({page}, testInfo) => {
      await gotoRoute(page, 'monitoring', colorMode);
      await expect(page.locator('h2#which-side-binds ~ [data-table-overflow="true"]')).toHaveCount(1);
      await expectNoAxeViolations(page, testInfo);
    });

    test('a docs page has no WCAG violations with the menu open', async ({page}, testInfo) => {
      await gotoRoute(page, 'deliveryGuarantees', colorMode);
      await page.getByRole('button', {name: 'Menu', exact: true}).click();
      await expect(page.locator('.navbar-sidebar')).toHaveCSS('opacity', '1');
      await expectNoAxeViolations(page, testInfo);
    });
  });
}

/**
 * Sweeps the header with its search open. The results lie over the page, and
 * axe would measure the part of a link they leave uncovered, so the scan stops
 * at the header.
 */
for (const colorMode of MODES) {
  for (const viewport of ['desktop', 'phone'] as const) {
    test.describe(`open search, ${viewport}, color mode: ${colorMode}`, () => {
      test.use({colorMode, viewport: VIEWPORTS[viewport]});

      // Regression for #3095.
      test('results have no WCAG violations', async ({page}, testInfo) => {
        await gotoRoute(page, 'kafkaSource', colorMode);
        await searchHeader(page, 'offset');
        await expectNoAxeViolations(page, testInfo, {include: '.navbar'});
      });

      test('"No results" has no WCAG violations', async ({page}, testInfo) => {
        await gotoRoute(page, 'kafkaSource', colorMode);
        await searchHeader(page, 'zzqqxx', 'none');
        await expectNoAxeViolations(page, testInfo, {include: '.navbar'});
      });
    });
  }
}
