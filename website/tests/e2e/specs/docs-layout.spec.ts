import type {Locator, Page} from '@playwright/test';

import {expect, test} from '../fixtures';
import {gotoRoute, settleColorMode} from '../helpers/navigate';
import {MISSING_ROUTE, REFLOW, VIEWPORTS} from '../helpers/routes';

test.use({colorMode: 'light'});

const sidebar = (page: Page) => page.locator('.theme-doc-sidebar-container .theme-doc-sidebar-menu');

test.describe('reading column', () => {
  test('holds a readable measure and size on a desktop', async ({page, colorMode}) => {
    await page.setViewportSize({width: 1440, height: 900});
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    const text = page.locator('.theme-doc-markdown > p').first();
    const {width} = (await text.boundingBox())!;
    expect(width).toBeGreaterThanOrEqual(680);
    expect(width).toBeLessThanOrEqual(720);
    await expect(text).toHaveCSS('font-size', '19px');
  });

  test('sets 18px text on a phone', async ({page, colorMode}) => {
    await page.setViewportSize(VIEWPORTS.phone);
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    await expect(page.locator('.theme-doc-markdown > p').first()).toHaveCSS('font-size', '18px');
  });

  // The computed `font-family` is the declared list whether or not a face
  // loaded, so this reads the faces the page fetched.
  test('loads the text and code faces', async ({page, colorMode}) => {
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    const loaded = await page.evaluate(() =>
      Array.from(document.fonts as unknown as Iterable<FontFace>).filter((face) => face.status === 'loaded').map((face) => face.family.replace(/["']/g, '')),
    );
    expect(loaded).toContain('Atkinson Hyperlegible Next Variable');
    expect(loaded).toContain('Atkinson Hyperlegible Mono Variable');
  });
});

/** Pins the sidebar's two groups: pages for people who run Spate, then pages for people who change it. */
test('the sidebar groups its entries by reader', async ({page, colorMode}) => {
  await page.setViewportSize(VIEWPORTS.desktop);
  await gotoRoute(page, 'deliveryGuarantees', colorMode);
  const entries = await sidebar(page)
    .locator(':scope > li')
    .evaluateAll((items) => items.map((li) => (li.querySelector('.menu__link') ?? li).textContent!.trim()));
  const [use, reference, built, invariants, decisions] = [
    'Use Spate',
    'Reference',
    'How Spate is built',
    'Spate invariants',
    'Decisions',
  ].map((label) => entries.indexOf(label));
  expect(use, entries.join(', ')).toBe(0);
  expect(reference).toBeGreaterThan(use);
  expect(built).toBeGreaterThan(reference);
  expect(invariants).toBe(built + 1);
  expect(decisions).toBeGreaterThan(invariants);
  expect(entries.filter((label) => label === 'Introduction')).toHaveLength(1);
  expect(entries).not.toContain('Metrics');
});

test('the metrics page is listed under Reference', async ({page, colorMode}) => {
  await page.setViewportSize(VIEWPORTS.desktop);
  await gotoRoute(page, 'metrics', colorMode);
  const reference = sidebar(page).locator(':scope > li').filter({has: page.getByRole('link', {name: 'Reference', exact: true})});
  await expect(reference.getByRole('link', {name: 'Metrics', exact: true})).toHaveAttribute('href', '/docs/user/reference/metrics');
});

test.describe('phone menu', () => {
  test.use({viewport: VIEWPORTS.phone});

  test('opens from the keyboard, holds the docs tree and gives focus back', async ({page, colorMode}) => {
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    const menu = page.getByRole('button', {name: 'Menu', exact: true});
    await menu.focus();
    await page.keyboard.press('Enter');
    const panel = page.locator('.navbar-sidebar');
    await expect(panel.getByRole('link', {name: 'Delivery guarantees'})).toBeVisible();
    const close = panel.locator('.navbar-sidebar__close');
    await expect(close).toBeFocused();
    await page.keyboard.press('Enter');
    await expect(menu).toBeFocused();
  });

  // axe files text in its ground's own colour as undecided, so the sweep passes it.
  test('the bar back to the main menu is readable and nothing covers the close button', async ({page, colorMode}) => {
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    await page.getByRole('button', {name: 'Menu', exact: true}).click();
    const back = page.locator('.navbar-sidebar__back');
    await expect(back).toHaveCSS('color', 'rgb(23, 24, 28)');
    await expect(back).toHaveCSS('background-color', 'rgb(241, 241, 239)');
    // The menu slides in, so this polls until it is over the search box.
    await expect
      .poll(
        () =>
          page.evaluate(() => {
            const search = document.querySelector('.navbar__search-input')!.getBoundingClientRect();
            const hit = document.elementFromPoint(search.x + search.width / 2, search.y + search.height / 2);
            return Boolean(hit?.closest('.navbar-sidebar'));
          }),
        {message: 'the menu covers the header search box'},
      )
      .toBe(true);
  });

  test('sits clear of the search box', async ({page, colorMode}) => {
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    const search = (await page.locator('.navbar__search-input').boundingBox())!;
    const menu = (await page.getByRole('button', {name: 'Menu', exact: true}).boundingBox())!;
    expect(search.x + search.width).toBeLessThanOrEqual(menu.x);
  });
});

/** The header's 16px gap, less a pixel for rounding. */
const HEADER_GAP = 15;

const box = async (locator: Locator) => (await locator.boundingBox())!;

test.describe('header with the wordmark', () => {
  // 393px is the widest window in which the open search box hides the wordmark.
  for (const width of [390, 393, 394]) {
    test(`the open search box keeps its distance at ${width}px`, async ({page, colorMode}) => {
      await page.setViewportSize({width, height: 844});
      await gotoRoute(page, 'deliveryGuarantees', colorMode);
      const search = page.locator('.navbar__search-input');
      await search.focus();
      // The box widens over a transition, from 46px to 144px.
      await expect.poll(async () => (await box(search)).width).toBeGreaterThan(143);

      const wordmark = page.locator('.navbar .navbar__logo img:visible').first();
      const {x, width: wide} = await box(search);
      if (width > 393) await expect(wordmark).toBeVisible();
      if (await wordmark.isVisible()) {
        const logo = await box(wordmark);
        expect(x - (logo.x + logo.width), 'wordmark to search box').toBeGreaterThanOrEqual(HEADER_GAP);
      }
      const menu = await box(page.getByRole('button', {name: 'Menu', exact: true}));
      expect(menu.x - (x + wide), 'search box to Menu').toBeGreaterThanOrEqual(HEADER_GAP);
      expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0);
    });
  }

  test('the links clear the wordmark at 997px, the narrowest window that shows them', async ({page, colorMode}) => {
    await page.setViewportSize({width: 997, height: 844});
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    const logo = await box(page.locator('.navbar .navbar__logo img:visible').first());
    const links = await box(page.locator('.site-nav__links'));
    expect(links.x - (logo.x + logo.width)).toBeGreaterThanOrEqual(HEADER_GAP);
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0);
  });

  test('the open menu fits the wordmark beside its buttons at 320px', async ({page, colorMode}) => {
    await page.setViewportSize(REFLOW);
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    await page.getByRole('button', {name: 'Menu', exact: true}).click();
    const bar = page.locator('.navbar-sidebar__brand');
    // The menu slides in with all its parts, so this polls until it stops at the left edge.
    await expect.poll(async () => (await box(bar)).x).toBe(0);
    const logo = await box(bar.locator('img:visible').first());
    const toggle = await box(bar.locator('button:visible').first());
    const close = await box(bar.locator('.navbar-sidebar__close'));
    const panel = await box(bar);
    expect(toggle.x).toBeGreaterThanOrEqual(logo.x + logo.width);
    expect(close.x).toBeGreaterThanOrEqual(toggle.x + toggle.width);
    expect(close.x + close.width).toBeLessThanOrEqual(panel.x + panel.width);
    expect(logo.y).toBeGreaterThanOrEqual(panel.y);
    expect(logo.y + logo.height).toBeLessThanOrEqual(panel.y + panel.height);
  });
});

/** Doubles the root size, with transitions off so the search box has its new width at once. */
const doubleText = (page: Page) =>
  page.addStyleTag({content: 'html { font-size: 200% !important; } * { transition: none !important; }'});

/** WCAG 2.2 SC 1.4.4, with the root size doubled the way a browser's text size setting does. */
for (const route of ['deliveryGuarantees', 'kafkaSource', 'metrics', 'sqsFeed', 'kafkaFeed', 'shutdown', 'home', 'connectors'] as const) {
  test(`${route} at 200% text leaves no horizontal page scroll`, async ({page, colorMode}) => {
    await page.setViewportSize({width: 1280, height: 900});
    await gotoRoute(page, route, colorMode);
    await doubleText(page);
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0);
  });
}

for (const width of [997, 1280]) {
  test(`the header's parts stay apart at 200% text and ${width}px`, async ({page, colorMode}) => {
    await page.setViewportSize({width, height: 900});
    await gotoRoute(page, 'connectors', colorMode);
    await doubleText(page);
    const header = page.locator('.navbar__inner');
    const parts = [
      await box(header.locator('.navbar__logo')),
      await box(header.locator('.site-nav__links')),
      await box(header.locator('.navbar__search-input')),
      await box(header.locator('.site-nav__mode')),
    ];
    for (const [i, part] of parts.slice(1).entries()) {
      expect(part.x).toBeGreaterThanOrEqual(parts[i].x + parts[i].width);
    }
    const last = parts[parts.length - 1];
    expect(last.x + last.width).toBeLessThanOrEqual(width);
    const bar = await box(page.locator('.navbar'));
    expect(parts[1].y + parts[1].height).toBeLessThanOrEqual(bar.y + bar.height);
  });
}

/** WCAG 2.2 SC 1.4.10: a page scrolls in one direction at 320px. Wide tables and code scroll in their own frames. */
test.describe('reflow at 320px', () => {
  test.use({viewport: REFLOW});

  const overflow = (page: Page) =>
    page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);

  for (const route of ['deliveryGuarantees', 'kafkaSource', 'metrics', 'sqsFeed', 'kafkaFeed', 'home', 'connectors', 'brand', 'privacy', 'benchmarks', 'blog'] as const) {
    test(`${route} has no horizontal page scroll`, async ({page, colorMode}) => {
      await gotoRoute(page, route, colorMode);
      expect(await overflow(page)).toBeLessThanOrEqual(0);
    });
  }

  test('the 404 page has no horizontal page scroll', async ({page, colorMode}) => {
    await page.goto(MISSING_ROUTE);
    await settleColorMode(page, colorMode);
    expect(await overflow(page)).toBeLessThanOrEqual(0);
  });

  test('the search box in use leaves no horizontal page scroll', async ({page, colorMode}) => {
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    await page.locator('.navbar__search-input').focus();
    expect(await overflow(page)).toBeLessThanOrEqual(0);
  });
});
