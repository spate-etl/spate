import type {Page} from '@playwright/test';

import {expect, test} from '../fixtures';
import {expectNoAxeViolations} from '../helpers/axe';
import {ratio} from '../helpers/contrast';
import {gotoRoute} from '../helpers/navigate';
import {VIEWPORTS} from '../helpers/routes';
import {headerSearch, searchHeader} from '../helpers/search';
import {setBrowserText} from '../helpers/text';

/** WCAG 2.2 SC 1.4.3, text contrast. */
const FLOOR = 4.5;

const options = (page: Page) => headerSearch(page).getByRole('option');

const panel = (page: Page) => headerSearch(page).locator('[class*="dropdownMenu_"]');

const allResults = (page: Page) => page.getByRole('option', {name: 'See all results'});

/** Each piece of text in the open results, with its colour and the ground painted behind it. */
async function resultText(page: Page) {
  return panel(page).evaluate((menu) =>
    Array.from(menu.querySelectorAll('span, mark, a'))
      .filter((el) => Array.from(el.childNodes).some((node) => node.nodeType === Node.TEXT_NODE && node.textContent!.trim()))
      .map((el) => {
        let ground: Element = el;
        while (getComputedStyle(ground).backgroundColor === 'rgba(0, 0, 0, 0)') ground = ground.parentElement!;
        return {
          text: el.textContent!,
          selected: el.closest('[aria-selected="true"]') !== null,
          colour: getComputedStyle(el).color,
          ground: getComputedStyle(ground).backgroundColor,
        };
      }),
  );
}

/** The places in the list of the options marked selected, and of the one the input names as active. */
async function selection(page: Page) {
  const active = await page.locator('.navbar__search-input').getAttribute('aria-activedescendant');
  return options(page).evaluateAll(
    (all, id) => ({
      selected: all.flatMap((option, i) => (option.getAttribute('aria-selected') === 'true' ? [i] : [])),
      active: all.findIndex((option) => option.id === id),
    }),
    active,
  );
}

/** How far the open results pass each side of the window, in pixels. */
async function cutOff(page: Page) {
  const {x, width} = (await panel(page).boundingBox())!;
  return {left: Math.max(0, -x), right: Math.max(0, x + width - page.viewportSize()!.width)};
}

/** How far the text of any result passes its own row, in pixels. */
async function spill(page: Page) {
  return panel(page).evaluate((menu) =>
    Math.max(
      ...Array.from(menu.querySelectorAll('[class*="suggestion_"]')).flatMap((row) => {
        const {top, bottom} = row.getBoundingClientRect();
        return Array.from(row.querySelectorAll('[class*="hitTitle_"], [class*="hitPath_"]')).flatMap((text) => {
          const box = text.getBoundingClientRect();
          return [top - box.top, box.bottom - bottom];
        });
      }),
    ),
  );
}

/** How far the first match is outside the part of the results that is in the window, in pixels. */
async function hidden(page: Page, selector: string) {
  return panel(page).evaluate((menu, css) => {
    const box = menu.getBoundingClientRect();
    const {top, bottom} = menu.querySelector(css)!.getBoundingClientRect();
    return Math.max(0, box.top - top, bottom - Math.min(box.bottom, innerHeight));
  }, selector);
}

/** How far the results can scroll up and down from where they are, in pixels. */
async function scrollRoom(page: Page) {
  return panel(page).evaluate((menu) => ({up: menu.scrollTop, down: menu.scrollHeight - menu.clientHeight - menu.scrollTop}));
}

for (const colorMode of ['light', 'dark'] as const) {
  test.describe(`search results: ${colorMode}`, () => {
    test.use({colorMode, viewport: VIEWPORTS.desktop});

    // Regression for #3094. axe leaves a result undecided when its text is cut
    // short, so this measures the colours.
    test('every result is readable, the selected one included', async ({page}) => {
      await gotoRoute(page, 'kafkaSource', colorMode);
      await searchHeader(page, 'offset');

      const text = await resultText(page);
      expect(text.filter(({selected}) => selected)).not.toEqual([]);
      expect(text.filter(({selected}) => !selected)).not.toEqual([]);
      expect(text.filter(({colour, ground}) => ratio(colour, ground) < FLOOR)).toEqual([]);
    });

    test('"See all results" is readable and marked when it is selected', async ({page}) => {
      await gotoRoute(page, 'kafkaSource', colorMode);
      const input = await searchHeader(page, 'offset');
      const link = async () => (await resultText(page)).find(({text}) => text === 'See all results')!;
      const before = await link();
      await input.press('ArrowUp');
      await expect(allResults(page)).toHaveAttribute('aria-selected', 'true');

      expect((await link()).ground).not.toBe(before.ground);
      // The text changes color through a transition.
      await expect
        .poll(async () => {
          const {colour, ground} = await link();
          return ratio(colour, ground);
        })
        .toBeGreaterThanOrEqual(FLOOR);
    });
  });
}

test.describe('search from the keyboard', () => {
  test.use({colorMode: 'light', viewport: VIEWPORTS.desktop});

  test('the arrow keys reach every result and "See all results"', async ({page, colorMode}) => {
    await gotoRoute(page, 'kafkaSource', colorMode);
    const input = await searchHeader(page, 'offset');
    const last = (await options(page).count()) - 1;
    await expect(options(page).nth(last)).toHaveText('See all results');

    const at = (i: number) => ({selected: [i], active: i});
    expect(await selection(page)).toEqual(at(0));
    for (let i = 1; i <= last; i++) {
      await input.press('ArrowDown');
      expect(await selection(page)).toEqual(at(i));
    }
    await input.press('ArrowDown');
    expect(await selection(page)).toEqual(at(0));
    for (let i = last; i >= 0; i--) {
      await input.press('ArrowUp');
      expect(await selection(page)).toEqual(at(i));
    }
  });

  for (const key of ['Enter', 'Tab']) {
    test(`${key} opens "See all results" when it is selected`, async ({page, colorMode}) => {
      await gotoRoute(page, 'kafkaSource', colorMode);
      const input = await searchHeader(page, 'offset');
      await input.press('ArrowUp');
      await input.press(key);
      await expect(page).toHaveURL(/\/search\/?\?q=offset$/);
    });

    test(`${key} opens a result reached past "See all results"`, async ({page, colorMode}) => {
      await gotoRoute(page, 'kafkaSource', colorMode);
      const input = await searchHeader(page, 'offset');
      await input.press('ArrowUp');
      await input.press('ArrowDown');
      await input.press(key);
      await expect(page).toHaveURL(/\/docs\/.*_highlight=offset/);
    });
  }

  for (const key of ['Shift+Tab', 'Alt+Tab']) {
    test(`${key} does not open "See all results" when it is selected`, async ({page, colorMode}) => {
      await gotoRoute(page, 'kafkaSource', colorMode);
      const url = page.url();
      const input = await searchHeader(page, 'offset');
      await input.press('ArrowUp');
      await input.press(key);
      // Firefox leaves the focus in the box on Alt+Tab. Escape closes the list there.
      if (key === 'Alt+Tab') await input.press('Escape');
      await expect(input).not.toBeFocused();
      await expect(allResults(page)).toHaveCount(0);
      expect(page.url()).toBe(url);
    });
  }

  test('the mouse leaving a result selects nothing', async ({page, colorMode}) => {
    await gotoRoute(page, 'kafkaSource', colorMode);
    const input = await searchHeader(page, 'offset');
    await input.press('ArrowDown');
    await options(page).nth(3).hover();
    await expect(options(page).nth(3)).toHaveAttribute('aria-selected', 'true');
    await page.mouse.move(5, 700);
    await expect.poll(async () => (await selection(page)).selected).toEqual([]);
  });
});

test.describe('search without results', () => {
  test.use({colorMode: 'light', viewport: VIEWPORTS.desktop});

  test('"No results" is announced, and a corrected query opens the list', async ({page, colorMode}, testInfo) => {
    await gotoRoute(page, 'kafkaSource', colorMode);
    const announced = page.locator('.navbar').getByRole('status');
    await expect(announced).toHaveText('');
    const input = await searchHeader(page, 'zzqqxx', 'none');
    await expect(announced).toHaveText('No results');
    expect((await announced.boundingBox())!.width, 'the announcement is not drawn').toBeLessThanOrEqual(1);
    await expect(input).toHaveAttribute('aria-expanded', 'false');

    await searchHeader(page, 'offset');
    await expect(announced).toHaveText('');
    await expect(input).toHaveAttribute('aria-expanded', 'true');
    await expect(page.locator('.navbar').getByRole('listbox').getByRole('option')).not.toHaveCount(0);
    await expectNoAxeViolations(page, testInfo, {include: '.navbar'});

    await input.press('Escape');
    await expect(input).toHaveAttribute('aria-expanded', 'false');
    await expect(announced).toHaveText('');
  });
});

test.describe('search box', () => {
  test.use({colorMode: 'light'});

  // The plugin says the list is open whenever the box gets the focus.
  test('an empty box does not say that a list is open', async ({page, colorMode}) => {
    await page.setViewportSize(VIEWPORTS.desktop);
    await gotoRoute(page, 'kafkaSource', colorMode);
    const input = await searchHeader(page, 'offset');
    await input.fill('');
    await input.press('Escape');
    await expect(input).not.toBeFocused();
    await input.focus();
    await expect(input).toHaveAttribute('aria-expanded', 'false');
  });

  test('a query left in the closed box on a phone does not widen it', async ({page, colorMode}) => {
    await page.setViewportSize(VIEWPORTS.phone);
    await gotoRoute(page, 'kafkaSource', colorMode);
    const box = page.locator('.navbar__search-input');
    const closed = (await box.boundingBox())!.width;
    const input = await searchHeader(page, 'offset');
    await input.press('Escape');
    await expect(input).toHaveValue('offset');
    await expect.poll(async () => (await box.boundingBox())!.width).toBe(closed);
  });
});

test.describe('clear button', () => {
  test.use({colorMode: 'light'});

  for (const viewport of ['desktop', 'phone'] as const) {
    test(`it has a name, clears the box and covers no text: ${viewport}`, async ({page, colorMode}) => {
      await page.setViewportSize(VIEWPORTS[viewport]);
      await gotoRoute(page, 'kafkaSource', colorMode);
      const input = await searchHeader(page, 'offset');
      const clear = page.getByRole('button', {name: 'Clear search'});
      const gap = async () => {
        const textEnd = await input.evaluate((el) => {
          const {right} = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return right - parseFloat(style.borderRightWidth) - parseFloat(style.paddingRight);
        });
        return (await clear.boundingBox())!.x - textEnd;
      };
      // The box widens with a transition on a phone.
      await expect.poll(gap).toBeGreaterThanOrEqual(0);
      if (viewport === 'desktop') {
        // The button stays when the box loses the focus.
        await input.press('Escape');
        await expect(input).not.toBeFocused();
        expect(await gap()).toBeGreaterThanOrEqual(0);
        await input.focus();
      }

      // On a phone the button hides when the box loses focus, so a press must not move it.
      await clear.click();
      await expect(input).toHaveValue('');
      await expect(input).toBeFocused();
      await expect(options(page)).toHaveCount(0);
    });
  }
});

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
      await searchHeader(page, 'offset');
      await expect.poll(() => cutOff(page)).toEqual({left: 0, right: 0});
    });
  }

  for (const {width, text} of [
    {width: 390, text: 32},
    {width: 997, text: 16},
  ]) {
    test(`the results line up with the search box at ${width}px with ${text}px text, where Menu is not beside it`, async ({page, colorMode}) => {
      await page.setViewportSize({width, height: 844});
      await gotoRoute(page, 'kafkaSource', colorMode);
      if (text !== 16) await setBrowserText(page, text);
      await searchHeader(page, 'offset');
      const right = async (selector: string) => {
        const {x, width} = (await page.locator(selector).boundingBox())!;
        return x + width;
      };
      const box = await right('.navbar__search-input');
      expect(await right('.navbar__search [class*="dropdownMenu_"]')).toBeCloseTo(box, 0);
      expect(await cutOff(page)).toEqual({left: 0, right: 0});
    });
  }
});

// Regression for #3106.
test.describe('search results: height', () => {
  test.use({colorMode: 'light'});

  for (const {width, height, text} of [
    {width: 844, height: 390, text: 16},
    {width: 390, height: 844, text: 24},
    {width: 390, height: 844, text: 32},
    // The links take three rows here, and the header is taller.
    {width: 997, height: 600, text: 32},
    {width: 1121, height: 600, text: 32},
  ]) {
    test(`every result is whole and can be reached at ${width}x${height} with ${text}px text`, async ({page, colorMode}) => {
      await page.setViewportSize({width, height});
      await gotoRoute(page, 'kafkaSource', colorMode);
      if (text !== 16) await setBrowserText(page, text);
      const input = await searchHeader(page, 'offset');
      expect(await spill(page)).toBeLessThanOrEqual(0);

      const count = await options(page).count();
      for (const key of ['ArrowDown', 'ArrowUp']) {
        for (let i = 1; i <= count; i++) {
          await input.press(key);
          expect(await hidden(page, '[aria-selected="true"]'), `${key} ${i}`).toBeLessThan(1);
          // The space round the results is 12px, and shows beside the last option and the first.
          if (key === 'ArrowUp' && i === 1) expect((await scrollRoom(page)).down).toBeLessThan(6);
          if (key === 'ArrowUp' && i === count) expect((await scrollRoom(page)).up).toBe(0);
        }
      }

      const {x, y} = (await panel(page).boundingBox())!;
      await page.mouse.move(x + 60, y + 40);
      await page.mouse.wheel(0, 3000);
      await expect.poll(() => hidden(page, 'a')).toBeLessThan(1);

      await searchHeader(page, 'offse');
      await expect.poll(() => hidden(page, '[class*="suggestion_"]')).toBeLessThan(1);
    });
  }

  test('the arrow keys go through the results in order under a mouse that is not moving', async ({page, colorMode}) => {
    await page.setViewportSize({width: 844, height: 390});
    await gotoRoute(page, 'kafkaSource', colorMode);
    const input = await searchHeader(page, 'offset');
    const box = (await panel(page).boundingBox())!;
    const mouse = {x: box.x + 150, y: box.y + box.height / 2};
    const under = () => page.evaluate(({x, y}) => document.elementFromPoint(x, y)!.closest('[role="option"]')?.id, mouse);
    const selected = async () => (await selection(page)).selected;
    // It stops at a different place in the result from where it entered.
    await page.mouse.move(mouse.x - 4, mouse.y);
    await page.mouse.move(mouse.x, mouse.y);
    await expect.poll(selected).not.toEqual([0]);
    const [start] = await selected();

    const count = await options(page).count();
    let entered = 0;
    for (let i = 1; i <= count; i++) {
      const before = await under();
      await page.evaluate(() => {
        const seen = new Promise((resolve) => window.addEventListener('mouseover', resolve, {capture: true, once: true}));
        Object.assign(window, {seen});
      });
      await input.press('ArrowDown');
      if ((await under()) !== before) {
        entered += 1;
        // The plugin selects what the mouse enters in a later task.
        await page.evaluate(async () => {
          await (window as unknown as {seen: Promise<unknown>}).seen;
          await new Promise((resolve) => setTimeout(resolve));
        });
      }
      expect(await selected(), `ArrowDown ${i}`).toEqual([(start + i) % count]);
    }
    expect(entered, 'a result moved under the mouse').toBeGreaterThan(0);

    // The mouse selects again once its wheel turns or it enters another result.
    const isUnder = (y: number) =>
      page.evaluate(({x, y}) => document.elementFromPoint(x, y)!.closest('[role="option"]')?.getAttribute('aria-selected') === 'true', {x: mouse.x, y});
    await page.mouse.wheel(0, 3000);
    await expect.poll(async () => (await scrollRoom(page)).down).toBeLessThan(6);
    await expect.poll(() => isUnder(mouse.y)).toBe(true);
    await input.press('ArrowUp');
    await page.mouse.move(mouse.x, mouse.y + 60);
    await expect.poll(() => isUnder(mouse.y + 60)).toBe(true);
  });

  test('a key that is not an arrow leaves the results where the wheel put them', async ({page, colorMode}) => {
    await page.setViewportSize({width: 844, height: 390});
    await gotoRoute(page, 'kafkaSource', colorMode);
    const input = await searchHeader(page, 'offset');
    // The mouse is in the space round the results, so the first one stays selected.
    const {x, y} = (await panel(page).boundingBox())!;
    await page.mouse.move(x + 4, y + 40);
    await page.mouse.wheel(0, 3000);
    await expect.poll(async () => (await scrollRoom(page)).down).toBeLessThan(6);
    expect((await selection(page)).selected).toEqual([0]);
    await input.press('Shift');
    expect((await scrollRoom(page)).down).toBeLessThan(6);
  });

  test('the results end above the keyboard of a phone', async ({page, colorMode}) => {
    await page.setViewportSize({width: 390, height: 844});
    await gotoRoute(page, 'kafkaSource', colorMode);
    await searchHeader(page, 'offset');
    // No browser here can open a keyboard, so this reports the size one leaves.
    const visible = async (height: number, scale: number) => {
      await page.evaluate((view) => {
        for (const [name, value] of Object.entries(view)) Object.defineProperty(visualViewport, name, {value, configurable: true});
        visualViewport!.dispatchEvent(new Event('resize'));
      }, {height, scale});
      const box = (await panel(page).boundingBox())!;
      return {end: box.y + box.height, height: box.height};
    };
    expect((await visible(480, 1)).end).toBeLessThanOrEqual(480);
    expect((await visible(844, 1)).end).toBeGreaterThan(480);
    // Zooming in with two fingers leaves the results as they are.
    expect((await visible(422, 2)).end).toBeGreaterThan(480);
    // Held sideways, a phone can have less room above its keyboard than the header takes.
    expect((await visible(70, 1)).height).toBeGreaterThan(56);
  });
});
