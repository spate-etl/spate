import AxeBuilder from '@axe-core/playwright';
import type {Page} from '@playwright/test';

import {expect, test} from '../fixtures';
import type {ColorMode} from '../fixtures';
import {expectNoAxeViolations, formatViolations} from '../helpers/axe';
import {gotoRoute} from '../helpers/navigate';
import {VIEWPORTS} from '../helpers/routes';

const MODES: ColorMode[] = ['light', 'dark'];

/**
 * Waits for the Metrics table's wrapper to publish the overflow it measures
 * at this viewport. `MarkdownTable` measures in an effect, so the
 * server-rendered markup carries `data-table-overflow="false"` and no
 * `tabindex`. An axe run inside that window reports
 * `scrollable-region-focusable` on a page that has not hydrated.
 */
async function waitForMetricsTableMeasured(page: Page): Promise<void> {
  await expect(page.locator('h2#metrics ~ [data-table-overflow="true"]')).toHaveCount(1);
}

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

    // Regression for #1660: an active entry in the sidebar once fell under
    // 4.5:1 on this page in dark mode.
    test('kafka tuning page has no WCAG violations', async ({page}, testInfo) => {
      await gotoRoute(page, 'kafkaTuning', colorMode);
      await expectNoAxeViolations(page, testInfo);
    });

    for (const route of ['deliveryGuarantees', 'benchmarks', 'blog'] as const) {
      test(`${route} page has no WCAG violations`, async ({page}, testInfo) => {
        await gotoRoute(page, route, colorMode);
        await expectNoAxeViolations(page, testInfo);
      });
    }

    // The Kafka source page carries the Metrics table #396 is about: at this
    // viewport it overflows its docs column. Anchored here rather than on
    // docs/METRICS.md, whose wider table would let the check pass for the
    // wrong reason: axe treats a scroll container as compliant once it has a
    // focusable descendant, and 8 of METRICS.md's 99 rows hold a link. This
    // table's cells hold only `<code>`, so nothing absorbs the check —
    // adding a link to a cell here would.
    test('kafka source page has no WCAG violations', async ({page}, testInfo) => {
      await gotoRoute(page, 'kafkaSource', colorMode);
      await waitForMetricsTableMeasured(page);
      await expectNoAxeViolations(page, testInfo);
    });

    // Regression for #396: the Metrics table's scroll frame is keyboard
    // focusable, so axe reports no scrollable-region-focusable violation.
    test('kafka source page Metrics table is keyboard scrollable (#396)', async ({page}, testInfo) => {
      await gotoRoute(page, 'kafkaSource', colorMode);
      await waitForMetricsTableMeasured(page);
      const results = await new AxeBuilder({page}).withRules(['scrollable-region-focusable']).analyze();

      await testInfo.attach('axe-results-396', {
        body: JSON.stringify(results, null, 2),
        contentType: 'application/json',
      });

      expect(results.violations, formatViolations(results.violations)).toEqual([]);
    });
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

    test('a docs page has no WCAG violations with the menu open', async ({page}, testInfo) => {
      await gotoRoute(page, 'deliveryGuarantees', colorMode);
      await page.getByRole('button', {name: 'Menu', exact: true}).click();
      await expect(page.locator('.navbar-sidebar')).toHaveCSS('opacity', '1');
      await expectNoAxeViolations(page, testInfo);
    });
  });
}
