import type {Locator, Page} from '@playwright/test';

import {expect, test} from '../fixtures';
import {expectNoAxeViolations} from '../helpers/axe';
import {ratio} from '../helpers/contrast';
import {gotoRoute} from '../helpers/navigate';
import {ROUTES, VIEWPORTS} from '../helpers/routes';
import {setBrowserText} from '../helpers/text';

/** The sections after the hero, in order. The benchmark's heading holds a measured figure. */
const SECTIONS = [
  'A record counts as done once it is written',
  /^Each core moves [\d.]+[Mk] rows a second$/,
  'Change the ends and keep the transform',
  'Connect what you already run',
  'What happens when something breaks',
  'Check these before you start',
  'How it was built and measured',
  'Run it on your laptop',
];

async function expectWholePage(page: Page): Promise<void> {
  await expect(page.getByRole('heading', {level: 1})).toHaveText(['Write the transform. Spate owns delivery.']);
  await expect(page.locator('main').getByRole('heading', {level: 2})).toHaveText(SECTIONS);
}

for (const colorMode of ['light', 'dark'] as const) {
  for (const [name, viewport] of Object.entries(VIEWPORTS)) {
    test.describe(`${colorMode}, ${name}`, () => {
      test.use({colorMode, viewport});
      test('the sections stand in order with no WCAG violations', async ({page}, testInfo) => {
        await gotoRoute(page, 'home', colorMode);
        await expectWholePage(page);
        await expectNoAxeViolations(page, testInfo);
      });
    });
  }
}

for (const colorMode of ['light', 'dark'] as const) {
  test.describe(`section backgrounds: ${colorMode}`, () => {
    test.use({colorMode});
    test('no two neighboring sections share a background', async ({page}) => {
      await gotoRoute(page, 'home', colorMode);
      const bands = await page
        .locator('.home-band')
        .evaluateAll((all) => all.map((band) => ({id: band.id, background: getComputedStyle(band).backgroundColor})));
      expect(bands).toHaveLength(SECTIONS.length);
      const shared = bands.filter((band, i) => band.background === bands[i - 1]?.background).map((band) => band.id);
      expect(shared).toEqual([]);
    });
  });
}

test.describe('without JavaScript', () => {
  test.use({javaScriptEnabled: false});
  test('the page reads in full', async ({page}) => {
    await page.goto(ROUTES.home);
    await expectWholePage(page);
    await expect(page.locator('.home-moment strong')).toHaveText([
      'The destination goes down',
      'The queue is full',
      'The destination is back',
      'Caught up',
    ]);
    await expect(page.locator('#transform pre')).toContainText('.try_map(');
    await expect(page.locator('#posts li')).toHaveCount(3);
  });
});

/**
 * What is wrong with the hero's layout: two texts that overlap, a text outside the page, a text the
 * shape touches, or the label for its inside that leaves it.
 */
function heroFaults(hero: Element): string[] {
  const shape = hero.querySelector('path')!;
  const toShape = shape.getScreenCTM()!.inverse();
  const inShape = (x: number, y: number) => shape.isPointInFill(new DOMPoint(x, y).matrixTransform(toShape));
  const lines = (el: Element) => {
    const range = document.createRange();
    range.selectNodeContents(el);
    return Array.from(range.getClientRects(), (box) => ({text: el.textContent!, box}));
  };
  const copy = Array.from(hero.querySelectorAll('h1, .home-hero__copy > p, .home-actions a'), (el) => ({el, inside: false}));
  const labels = Array.from(hero.querySelectorAll('.home-moment'), (el) => ({el, inside: el.hasAttribute('data-inside')}));
  const wide = getComputedStyle(labels[0].el).position === 'absolute';
  const parts = [...copy, ...labels].map(({el, inside}) => ({
    inside,
    text: el.textContent!,
    lines: (el.matches('.home-moment') ? Array.from(el.querySelectorAll('strong, .home-moment__note')) : [el]).flatMap(lines),
  }));
  const faults: string[] = [];
  for (const [i, part] of parts.entries()) {
    for (const {box} of part.lines) {
      if (box.left < 0 || box.right > innerWidth) faults.push(`${part.text} leaves the page`);
      for (const other of parts.slice(i + 1)) {
        for (const {box: b} of other.lines) {
          if (box.left < b.right && b.left < box.right && box.top < b.bottom && b.top < box.bottom) faults.push(`${part.text} meets ${other.text}`);
        }
      }
      for (let k = 0; k <= 20; k++) {
        const x = box.left + (box.width * k) / 20;
        for (const y of [box.top, box.bottom]) {
          if (inShape(x, y) !== (wide && part.inside)) faults.push(`${part.text} at ${Math.round(x)},${Math.round(y)}`);
        }
      }
    }
  }
  return [...new Set(faults)];
}

for (const [width, textSize, over] of [[390, 100, false], [1100, 100, false], [1280, 100, true], [1440, 100, true], [2560, 100, true], [1440, 200, false]] as const) {
  test(`the headline, the labels and the shape stay apart at ${width}px and ${textSize}% text`, async ({page, colorMode}) => {
    await page.setViewportSize({width, height: 900});
    await gotoRoute(page, 'home', colorMode);
    if (textSize === 200) await setBrowserText(page, 32);
    const hero = page.locator('.home-hero');
    await expect(hero.locator('.home-moment').first()).toHaveCSS('position', over ? 'absolute' : 'static');
    expect(await hero.evaluate(heroFaults)).toEqual([]);
  });
}

test('the kill and the stop, side by side, line up', async ({page, colorMode}) => {
  await page.setViewportSize(VIEWPORTS.desktop);
  await gotoRoute(page, 'home', colorMode);
  const charts = page.locator('#failures figure').getByRole('img');
  await expect(charts).toHaveCount(2);
  // The heights a reader compares: the drawing, its scale and times, its first two events, and the caption.
  const heights = await charts.evaluateAll((all) =>
    all.map((chart) => {
      const top = (el: Element) => Math.round(el.getBoundingClientRect().top * 10) / 10;
      const events = Array.from(chart.querySelectorAll('[data-event]'));
      const others = Array.from(chart.querySelectorAll('text')).filter((t) => !t.closest('[data-event]') && !/twice/.test(t.textContent!));
      return [chart, ...others, ...events.slice(0, 2).map((e) => e.querySelector('text')!), chart.closest('figure')!.querySelector('figcaption')!].map(top);
    }),
  );
  expect(heights[0].length).toBeGreaterThan(8);
  expect(heights[1]).toEqual(heights[0]);
});

/** The colour a focus ring has to stand out from: the nearest painted ground, or the hero's own. */
function ring(el: Element): {ring: string; ground: string; drawn: boolean} {
  let at: Element | null = el.parentElement;
  while (at && getComputedStyle(at).backgroundColor === 'rgba(0, 0, 0, 0)') at = at.parentElement;
  const style = getComputedStyle(el);
  return {
    ring: style.outlineColor,
    ground: getComputedStyle(at ?? document.body).backgroundColor,
    drawn: style.outlineStyle !== 'none' && Number.parseFloat(style.outlineWidth) >= 2,
  };
}

/** A code block scrolls sideways, so it takes the keyboard too. */
const stops = (page: Page): Locator => page.locator('main').locator('a[href], button, pre[tabindex="0"]').filter({visible: true});

for (const colorMode of ['light', 'dark'] as const) {
  test.describe(`by keyboard: ${colorMode}`, () => {
    test.use({colorMode});
    // WebKit leaves links out of the Tab order unless the reader turns them on.
    test.skip(({browserName}) => browserName === 'webkit');

    test('Tab reaches every link and button in reading order, each with a ring', async ({page}) => {
      await gotoRoute(page, 'home', colorMode);
      const all = await stops(page).all();
      expect(all.length).toBeGreaterThan(20);
      await all[0].focus();
      // A ring shows once the keyboard moves focus.
      await page.keyboard.press('Shift+Tab');
      for (const stop of all) {
        await page.keyboard.press('Tab');
        await expect(stop).toBeFocused();
        const seen = await stop.evaluate(ring);
        expect(seen.drawn, await stop.innerText()).toBe(true);
        expect(ratio(seen.ring, seen.ground), await stop.innerText()).toBeGreaterThanOrEqual(3);
      }
    });
  });
}
