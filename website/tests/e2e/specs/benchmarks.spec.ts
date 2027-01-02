import type {Page} from '@playwright/test';

import {expect, test} from '../fixtures';
import {expectNoAxeViolations} from '../helpers/axe';
import {gotoRoute} from '../helpers/navigate';
import {ROUTES, VIEWPORTS} from '../helpers/routes';

/** The sections in order, by id. Their headings change with the results. */
const SECTIONS = ['size', 'per-core', 'database', 'results', 'rules', 'limits', 'run'];

const slider = (page: Page) => page.getByRole('slider', {name: 'Rows a second, in millions'});
const play = (page: Page) => page.getByRole('button', {name: /^Replay at/});
const stop = (page: Page) => page.getByRole('button', {name: 'Stop the replay'});
const cores = (page: Page) => page.locator('.bench-cores strong').allTextContents();

async function expectWholePage(page: Page): Promise<void> {
  await expect(page.getByRole('heading', {level: 1})).toHaveText(/billion rows in/);
  expect(await page.locator('main section[id]').evaluateAll((all) => all.map((s) => s.id))).toEqual(SECTIONS);
  const systems = await page.locator('.bench-blocks li').count();
  expect(systems).toBeGreaterThan(1);
  await expect(page.locator('.bench-cores li')).toHaveCount(systems);
  await expect(page.locator('.bench-stack li')).toHaveCount(systems);
  expect(await page.locator('.bench-table tbody tr').count()).toBeGreaterThanOrEqual(systems);
}

for (const colorMode of ['light', 'dark'] as const) {
  for (const [name, viewport] of Object.entries(VIEWPORTS)) {
    test.describe(`${colorMode}, ${name}`, () => {
      test.use({colorMode, viewport});
      test('the sections stand in order with no WCAG violations', async ({page}, testInfo) => {
        await gotoRoute(page, 'benchmarks', colorMode);
        await expectWholePage(page);
        await expectNoAxeViolations(page, testInfo);
      });
    });
  }
}

test('every chart that draws a limited run says so', async ({page, colorMode}) => {
  await gotoRoute(page, 'benchmarks', colorMode);
  const limited = page.locator('.bench-blocks li', {has: page.locator('.bench-blocks__text', {hasText: 'slowed this run'})});
  const names = await limited.locator('.bench-blocks__text strong').allTextContents();
  for (const name of names) {
    for (const id of ['size', 'per-core', 'database']) {
      await expect(page.locator(`#${id}`)).toContainText(`slowed the ${name} run.`);
    }
  }
  await expect(page.locator('.bench-table td:last-child').getByText(/^(Yes|No|The test machine slowed it)$/)).toHaveCount(
    await page.locator('.bench-table tbody tr').count(),
  );
});

test('every row of the results names its insert format', async ({page, colorMode}) => {
  await gotoRoute(page, 'benchmarks', colorMode);
  const rows = page.locator('.bench-table tbody tr');
  expect(await rows.count()).toBeGreaterThan(0);
  await expect(rows.filter({hasText: /Native|RowBinary|JSONEachRow/})).toHaveCount(await rows.count());
});

test('the long format name stays on one line on a phone', async ({page, colorMode}) => {
  await page.setViewportSize(VIEWPORTS.phone);
  await gotoRoute(page, 'benchmarks', colorMode);
  const name = page.locator('.bench-table tbody th span', {hasText: /^RowBinaryWithNamesAndTypes$/}).first();
  expect(await name.evaluate((el) => el.clientHeight / parseFloat(getComputedStyle(el).lineHeight))).toBeLessThan(1.5);
});

test('the bars have one thickness and one gap between them', async ({page, colorMode}) => {
  await gotoRoute(page, 'benchmarks', colorMode);
  const boxes = await page.locator('.bench-blocks__box, .bench-hero__flood').evaluateAll((all) =>
    all.map((el) => {
      const {top, bottom, height} = el.getBoundingClientRect();
      return {top, bottom, height};
    }),
  );
  const bars = boxes.slice(0, -1);
  expect(new Set(bars.map((b) => Math.round(b.height))).size).toBe(1);
  // The last gap is the one above the orange band.
  const gaps = boxes.slice(1).map((b, i) => Math.round(b.top - boxes[i].bottom));
  expect(new Set(gaps).size, `gaps: ${gaps}`).toBe(1);
});

test('the slider changes the cores and stops at its ends', async ({page, colorMode}) => {
  await gotoRoute(page, 'benchmarks', colorMode);
  const before = await cores(page);
  await slider(page).press('ArrowRight');
  await expect(slider(page)).toHaveAttribute('aria-valuetext', '11 million rows a second');
  await expect(page.locator('.bench-rate strong')).toHaveText('11 million rows a second');
  expect(await cores(page)).not.toEqual(before);

  await slider(page).press('Home');
  await slider(page).press('ArrowLeft');
  await expect(slider(page)).toHaveValue('1');
  expect(await cores(page)).toContain('1 core');
  await slider(page).press('End');
  await slider(page).press('ArrowRight');
  await expect(slider(page)).toHaveValue('30');
});

test.describe('with motion', () => {
  test.use({reducedMotion: 'no-preference'});

  for (const [name, viewport] of Object.entries(VIEWPORTS)) {
    test(`the clock of the replay moves no text: ${name}`, async ({page, colorMode}) => {
      await page.setViewportSize(viewport);
      await gotoRoute(page, 'benchmarks', colorMode);
      // The sizes of the caption and the controls, before the replay and in each frame of it.
      const sizes = await page.evaluate(async () => {
        const [caption, controls] = ['.bench-hero__caption p', '.bench-replay'].map((s) => document.querySelector(s)!);
        const size = () => [caption, controls].map((el) => `${el.clientWidth}x${el.clientHeight}`).join(' ');
        const seen = new Set([size()]);
        const clocks = new Set<string>();
        controls.querySelector('button')!.click();
        // Past 100 seconds of the run, where the clock starts to show minutes.
        for (const end = performance.now() + 2500; performance.now() < end; ) {
          await new Promise(requestAnimationFrame);
          seen.add(size());
          clocks.add(controls.querySelector('span')?.textContent ?? '');
        }
        return {seen: [...seen], clocks: [...clocks]};
      });
      expect(sizes.clocks.some((clock) => / min /.test(clock))).toBe(true);
      expect(sizes.seen).toHaveLength(1);
    });
  }

  test('the replay starts, stops and leaves the blocks whole', async ({page, colorMode}) => {
    await gotoRoute(page, 'benchmarks', colorMode);
    const last = page.locator('.bench-blocks__fill').last();
    await play(page).click();
    await expect.poll(() => last.evaluate((el) => parseFloat((el as HTMLElement).style.width))).toBeLessThan(100);
    await stop(page).click();
    await expect(play(page)).toBeVisible();
    expect(await last.evaluate((el) => parseFloat((el as HTMLElement).style.width))).toBe(100);
  });
});

// The fixture asks for reduced motion.
test('there is no replay under reduced motion', async ({page, colorMode}) => {
  await gotoRoute(page, 'benchmarks', colorMode);
  await expect(slider(page)).toBeVisible();
  await expect(play(page)).toBeHidden();
});

test.describe('without JavaScript', () => {
  test.use({javaScriptEnabled: false});
  test('the page reads in full and no control shows', async ({page}) => {
    await page.goto(ROUTES.benchmarks);
    await expectWholePage(page);
    await expect(page.locator('.bench-rate strong')).toHaveText('10 million rows a second');
    await expect(slider(page)).toBeHidden();
    await expect(play(page)).toBeHidden();
  });
});
