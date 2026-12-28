import {expect, test} from '../fixtures';
import {expectNoAxeViolations} from '../helpers/axe';
import {labelFaults} from '../helpers/chart';
import {gotoRoute} from '../helpers/navigate';
import {VIEWPORTS} from '../helpers/routes';

/**
 * The bars in each chart drawing whose fill resolves to their own series' hatch inside that same
 * drawing, as `group-series`. A `url(#id)` resolves to the first element with that id in the
 * document, so a pattern in the other, hidden drawing does not count.
 */
function hatchedBars(): string[][] {
  return Array.from(document.querySelectorAll<SVGSVGElement>('article figure svg[role="img"]')).map((svg) =>
    Array.from(svg.querySelectorAll<SVGGElement>('[data-bar]'))
      .filter((g) => {
        const series = g.dataset.bar!.split('-')[1];
        const m = /url\("?#([^")]+)"?\)$/.exec(getComputedStyle(g.querySelector('rect')!).fill);
        if (!m || !m[1].endsWith(`-hatch-${series}`)) return false;
        const pattern = document.getElementById(m[1]);
        return pattern !== null && pattern.tagName === 'pattern' && svg.contains(pattern);
      })
      .map((g) => g.dataset.bar!),
  );
}

/**
 * Pins that the 0.3 release post's chart shows its column drawing on a desktop and its row drawing
 * on a phone, in both colour modes, with every label inside the drawing and apart from every other,
 * the three single-run bars hatched in each drawing, no horizontal page scroll, and no axe
 * violations.
 */
for (const colorMode of ['light', 'dark'] as const) {
  test.describe(`grouped bar chart: ${colorMode}`, () => {
    test.use({colorMode});
    for (const [viewport, size] of Object.entries(VIEWPORTS)) {
      test(`release post at ${viewport} width`, async ({page}, testInfo) => {
        await page.setViewportSize(size);
        await gotoRoute(page, 'releasePost03', colorMode);
        const figure = page.locator('article figure');
        await expect(figure).toHaveCount(1);
        const drawings = figure.locator('svg[role="img"]');
        // The column drawing comes first and the row drawing second.
        const visible = viewport === 'phone' ? 1 : 0;
        await expect(drawings.nth(visible)).toBeVisible();
        await expect(drawings.nth(1 - visible)).toBeHidden();
        await expect(figure.locator('svg[role="img"]:visible [data-value] text')).toHaveCount(8);
        expect(await figure.evaluate(labelFaults), 'chart labels').toEqual([]);
        // The static split at both sizes and the Kafka queue at 8 instances are single runs.
        const single = ['0-0', '1-0', '1-3'];
        expect(await page.evaluate(hatchedBars), 'hatched bars per drawing').toEqual([single, single]);
        const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
        expect(overflow, 'horizontal page scroll').toBeLessThanOrEqual(0);
        await expectNoAxeViolations(page, testInfo);
      });
    }
  });
}

/**
 * Pins that the blog's feeds carry the chart's caption and none of its inline SVG or legend, which
 * a feed reader would draw without the site's CSS.
 */
test('the blog feeds carry the chart caption and no inline SVG or legend', async ({request}) => {
  for (const feed of ['/blog/rss.xml', '/blog/atom.xml']) {
    const response = await request.get(feed);
    expect(response.ok(), feed).toBe(true);
    const body = await response.text();
    expect(body, feed).toContain('Decoded bytes per second across the fleet.');
    expect(body, feed).not.toMatch(/<svg\b|&lt;svg\b/);
    expect(body, feed).not.toMatch(/aria-label="Legend"|aria-label=&quot;Legend&quot;/);
  }
});
