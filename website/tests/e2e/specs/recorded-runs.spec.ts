import {expect, test} from '../fixtures';
import {expectNoAxeViolations} from '../helpers/axe';
import {labelFaults} from '../helpers/chart';
import {gotoRoute} from '../helpers/navigate';
import {VIEWPORTS} from '../helpers/routes';

const CHARTS = [
  {name: 'Records waiting at the source through an outage', events: ['destination down', 'destination back'], bars: false, hatched: false},
  {name: 'Batches written around a stop', events: ['asked to stop', 'exited', 'restarted'], bars: true, hatched: false},
  {name: 'Batches written around a kill', events: ['killed', 'restarted'], bars: true, hatched: true},
];

for (const colorMode of ['light', 'dark'] as const) {
  test.describe(`recorded runs: ${colorMode}`, () => {
    test.use({colorMode});
    for (const [viewport, size] of Object.entries(VIEWPORTS)) {
      test(`the three charts read at ${viewport} width`, async ({page}, testInfo) => {
        await page.setViewportSize(size);
        await gotoRoute(page, 'deliveryGuarantees', colorMode);
        const figures = page.locator('article figure');
        await expect(figures).toHaveCount(CHARTS.length);
        for (const [i, chart] of CHARTS.entries()) {
          const figure = figures.nth(i);
          const drawing = figure.getByRole('img', {name: chart.name, exact: true});
          // The other drawing is hidden, from a reader and from assistive technology.
          await expect(drawing).toHaveCount(1);
          await expect(drawing).toHaveAccessibleDescription(await figure.locator('figcaption').innerText());
          await expect(drawing.locator('[data-event] text')).toHaveText(chart.events);
          expect(await figure.evaluate(labelFaults), chart.name).toEqual([]);
          expect((await drawing.locator('[data-batch]').count()) > 0, `${chart.name} draws bars`).toBe(chart.bars);
          const again = drawing.locator('[data-again]');
          await expect(again).toHaveCount(chart.hatched ? 1 : 0);
          if (chart.hatched) {
            // A pattern in the hidden drawing paints nothing, so the fill has to name this one's.
            const own = await again.evaluate((el) => {
              const id = /#([^")]+)/.exec(getComputedStyle(el).fill)?.[1];
              const pattern = id === undefined ? null : document.getElementById(id);
              return pattern?.tagName === 'pattern' && el.closest('svg')!.contains(pattern);
            });
            expect(own, 'the repeated part takes its own hatch').toBe(true);
          }
        }
        expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0);
        await expectNoAxeViolations(page, testInfo);
      });
    }
  });
}

/** The versions sit inside link labels, which a component fills in. */
test('the conditions name what ran, in links the keyboard reaches', async ({page, colorMode}) => {
  await gotoRoute(page, 'deliveryGuarantees', colorMode);
  for (const name of [/^Kafka \d+\.\d+/, /^ClickHouse \d+\.\d+/]) {
    const link = page.locator('article p').getByRole('link', {name});
    await expect(link).toHaveCount(1);
    await link.focus();
    await page.keyboard.press('Shift+Tab');
    await page.keyboard.press('Tab');
    await expect(link).toBeFocused();
  }
});
