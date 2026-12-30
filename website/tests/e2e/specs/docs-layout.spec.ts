import type {Locator, Page} from '@playwright/test';

import {expect, test} from '../fixtures';
import {gotoRoute, settleColorMode} from '../helpers/navigate';
import {MISSING_ROUTE, REFLOW, type RouteName, VIEWPORTS} from '../helpers/routes';
import {openSearch} from '../helpers/search';
import {setBrowserText} from '../helpers/text';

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
    await expect(text).toHaveCSS('font-size', '16px');
  });

  test('sets 16px text on a phone', async ({page, colorMode}) => {
    await page.setViewportSize(VIEWPORTS.phone);
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    await expect(page.locator('.theme-doc-markdown > p').first()).toHaveCSS('font-size', '16px');
  });

  test('a post takes the docs text size', async ({page, colorMode}) => {
    await page.setViewportSize(VIEWPORTS.desktop);
    await gotoRoute(page, 'compressionPost', colorMode);
    await expect(page.locator('.markdown > p').first()).toHaveCSS('font-size', '16px');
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
  expect(entries).toContain('Develop Spate');
  const develop = entries.indexOf('Develop Spate');
  const use = entries.slice(0, develop);
  const guide = entries.slice(develop);
  expect(use.slice(0, 2)).toEqual(['Use Spate', 'Introduction']);
  expect(use.at(-1)).toBe('Reference');
  expect(guide.slice(0, 3)).toEqual(['Develop Spate', 'Introduction', 'Set up your clone']);
  expect(guide.slice(-2)).toEqual(['Spate invariants', 'Decisions']);
  // A page listed twice, or two pages under one name, repeats a label.
  for (const group of [use, guide]) expect(new Set(group).size).toBe(group.length);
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
  // 400px is the widest window in which the open search box hides the wordmark.
  for (const width of [390, 400, 401]) {
    test(`the open search box keeps its distance at ${width}px`, async ({page, colorMode}) => {
      await page.setViewportSize({width, height: 844});
      await gotoRoute(page, 'deliveryGuarantees', colorMode);
      const search = page.locator('.navbar__search-input');
      await search.focus();
      // The box widens on focus, from 46px to 144px.
      await expect.poll(async () => (await box(search)).width).toBeGreaterThan(143);

      const wordmark = page.locator('.navbar .navbar__logo img:visible').first();
      const {x, width: wide} = await box(search);
      if (width > 400) await expect(wordmark).toBeVisible();
      if (await wordmark.isVisible()) {
        const logo = await box(wordmark);
        expect(x - (logo.x + logo.width), 'wordmark to search box').toBeGreaterThanOrEqual(HEADER_GAP);
      }
      const menu = await box(page.getByRole('button', {name: 'Menu', exact: true}));
      expect(menu.x - (x + wide), 'search box to Menu').toBeGreaterThanOrEqual(HEADER_GAP);
      expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0);
    });
  }

  // Regression for #3105. Up to 18rem the search box has a row of its own. Above that it
  // opens beside Menu.
  for (const {width, text, ownRow} of [
    {width: 320, text: 20, ownRow: true},
    {width: 320, text: 24, ownRow: true},
    {width: 320, text: 32, ownRow: true},
    {width: 390, text: 32, ownRow: true},
    {width: 576, text: 32, ownRow: true},
    {width: 396, text: 16, ownRow: false},
    {width: 440, text: 24, ownRow: false},
    {width: 520, text: 24, ownRow: false},
    // The box is at its full width from 577px, open or closed.
    {width: 580, text: 28, ownRow: false},
  ]) {
    test(`Menu stays in place and works with the search box open at ${width}px and ${text}px text`, async ({page, colorMode}) => {
      await page.setViewportSize({width, height: 844});
      await gotoRoute(page, 'deliveryGuarantees', colorMode);
      if (text !== 16) await setBrowserText(page, text);
      const menu = page.getByRole('button', {name: 'Menu', exact: true});
      const closed = await box(menu);
      const search = await openSearch(page);
      if (ownRow) {
        const wordmark = page.locator('.navbar__inner .navbar__logo');
        await expect(wordmark).toBeVisible();
        const logo = await box(wordmark);
        await expect.poll(async () => (await box(search)).x).toBeCloseTo(logo.x, 0);
        await expect.poll(async () => (await box(search)).width).toBeCloseTo(closed.x + closed.width - logo.x, 0);
      } else {
        await expect.poll(async () => (await box(search)).width).toBeCloseTo(9 * text, 0);
      }
      expect(await box(menu)).toEqual(closed);
      expect(closed.x + closed.width).toBeLessThanOrEqual(width);
      expect(await pageScroll(page)).toBeLessThanOrEqual(0);

      // The press closes the search box, so a Menu that moved with it would miss the release.
      await page.mouse.click(closed.x + closed.width / 2, closed.y + closed.height - 4);
      await expect(menu).toHaveAttribute('aria-expanded', 'true');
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

/** Each part of a docs page that has a size of its own, with its size in px at the browser's default. */
const PARTS: Record<'desktop' | 'phone', Record<string, number>> = {
  desktop: {
    '.theme-doc-markdown > p': 16,
    '.theme-doc-markdown > p code': 14.72,
    '.theme-code-block pre code': 14.72,
    '.theme-code-block [class*="codeBlockTitle"]': 14,
    '.theme-doc-markdown h1': 36,
    '.theme-doc-markdown > h2': 24,
    '.theme-doc-markdown > h3': 20,
    '.theme-doc-markdown table': 15,
    '.reference-list__facts': 15,
    '.theme-doc-sidebar-container .theme-doc-sidebar-menu': 15,
    '.docs-group': 14,
    '.breadcrumbs__link': 14,
    '.table-of-contents': 14,
    '.theme-doc-toc-desktop::before': 14,
    '.site-nav__link': 16,
    '.navbar__search-input': 16,
    '.site-footer': 16,
  },
  phone: {'.site-nav__menu': 16, '.theme-doc-toc-mobile button': 16, '.theme-doc-toc-mobile ul': 15},
};

const sizes = (page: Page, parts: string[]) =>
  page.evaluate(
    (selectors) =>
      Object.fromEntries(
        selectors.map((selector) => {
          const [element, pseudo] = selector.split('::');
          const found = document.querySelector(element);
          return [selector, found ? Number(parseFloat(getComputedStyle(found, pseudo && `::${pseudo}`).fontSize).toFixed(2)) : null];
        }),
      ),
    parts,
  );

for (const device of ['desktop', 'phone'] as const) {
  test(`every part of a docs page on a ${device} follows the browser's text size`, async ({page, colorMode}) => {
    const parts = PARTS[device];
    await page.setViewportSize(VIEWPORTS[device]);
    await gotoRoute(page, 'kafkaSource', colorMode);
    if (device === 'phone') await page.locator('.theme-doc-toc-mobile button').click();
    expect(await sizes(page, Object.keys(parts))).toEqual(parts);
    await setBrowserText(page, 24);
    const larger = Object.fromEntries(Object.entries(parts).map(([part, px]) => [part, Number((px * 1.5).toFixed(2))]));
    expect(await sizes(page, Object.keys(parts))).toEqual(larger);
  });
}

const pageScroll = (page: Page) => page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);

/** WCAG 2.2 SC 1.4.4, with the browser's text size at twice its default. 360px is a narrow phone. */
for (const width of [360, 1280]) {
  for (const route of [
    'deliveryGuarantees',
    'kafkaSource',
    'metrics',
    'sqsFeed',
    'kafkaFeed',
    'shutdown',
    'architecture',
    'compressionPost',
    'blog',
    'home',
    'connectors',
    'benchmarks',
    'benchmarkSystem',
  ] as const) {
    test(`${route} at 200% text and ${width}px leaves no horizontal page scroll`, async ({page, colorMode}) => {
      await page.setViewportSize({width, height: 900});
      await gotoRoute(page, route, colorMode);
      await setBrowserText(page, 32);
      expect(await pageScroll(page)).toBeLessThanOrEqual(0);
    });
  }
}

test("a system page's tables scroll in their own frames on a phone", async ({page, colorMode}) => {
  await page.setViewportSize(VIEWPORTS.phone);
  await gotoRoute(page, 'benchmarkSystem', colorMode);
  const tables = await page.locator('.bench-profile__t').count();
  expect(tables).toBeGreaterThan(0);
  await expect(page.locator('[data-table-overflow="true"]:has(> .bench-profile__t)')).toHaveCount(tables);
  expect(await pageScroll(page)).toBeLessThanOrEqual(0);
});

/** At 24px text each frame is half as wide again, so the page inside it is wider than the default frame allows. */
for (const [route, selector, width, least] of [
  ['deliveryGuarantees', '.theme-doc-markdown > p', 1920, 1000],
  ['compressionPost', '.markdown > p', 1920, 1000],
  ['compressionPost', '.markdown > p', 1280, 640],
  ['benchmarks', '.site-container', 1440, 1181],
] as const satisfies readonly (readonly [RouteName, string, number, number])[]) {
  test(`${route} widens with its text at ${width}px`, async ({page, colorMode}) => {
    await page.setViewportSize({width, height: 900});
    await gotoRoute(page, route, colorMode);
    await setBrowserText(page, 24);
    expect((await box(page.locator(selector).first())).width).toBeGreaterThanOrEqual(least);
  });
}

/** 62rem, where the outline column gives way to the bar, is 1488px at 24px text and 992px at the default. */
for (const [text, width, column] of [[16, 997, true], [24, 1500, true], [24, 1480, false]] as const) {
  test(`the outline is a ${column ? 'column' : 'bar'} at ${text}px text and ${width}px`, async ({page, colorMode}) => {
    await page.setViewportSize({width, height: 900});
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    if (text !== 16) await setBrowserText(page, text);
    await expect(page.locator('.theme-doc-toc-desktop')).toBeVisible({visible: column});
    await expect(page.locator('.theme-doc-toc-mobile')).toBeVisible({visible: !column});
  });
}

/** From 997px to about 1100px the header takes three rows at this text size. */
for (const width of [390, 997, 1095, 1280]) {
  test(`a linked heading is clear of the header at 200% text and ${width}px`, async ({page, colorMode}) => {
    await page.setViewportSize({width, height: 844});
    await gotoRoute(page, 'kafkaSource', colorMode);
    await setBrowserText(page, 32);
    const heading = page.locator('.theme-doc-markdown > h2').nth(2);
    await heading.evaluate((el) => {
      location.hash = el.id;
    });
    await expect(heading).toBeInViewport();
    const header = await box(page.locator('.navbar'));
    await expect.poll(async () => (await box(heading)).y).toBeGreaterThanOrEqual(header.y + header.height);
  });
}

test('the homepage at 200% text and 320px leaves no horizontal page scroll', async ({page, colorMode}) => {
  await page.setViewportSize(REFLOW);
  await gotoRoute(page, 'home', colorMode);
  await setBrowserText(page, 32);
  expect(await pageScroll(page)).toBeLessThanOrEqual(0);
});

test('the search box takes the typeface of the page', async ({page, colorMode}) => {
  await gotoRoute(page, 'deliveryGuarantees', colorMode);
  const family = await page.locator('body').evaluate((body) => getComputedStyle(body).fontFamily);
  await expect(page.locator('.navbar__search-input')).toHaveCSS('font-family', family);
});

/** The hint reads "ctrl K" here. On a Mac it is the shorter "⌘ K". */
test.describe('the search shortcut hint off a Mac', () => {
  test.use({userAgent: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'});

  for (const {width, text, shown} of [
    {width: 577, text: 16, shown: false},
    {width: 996, text: 16, shown: false},
    {width: 997, text: 16, shown: true},
    {width: 1084, text: 28, shown: false},
    {width: 997, text: 32, shown: false},
    {width: 1228, text: 32, shown: false},
    {width: 1281, text: 32, shown: true},
  ]) {
    test(`${shown ? 'clears the placeholder' : 'is hidden'} at ${width}px and ${text}px text`, async ({page, colorMode}) => {
      await page.setViewportSize({width, height: 844});
      await gotoRoute(page, 'deliveryGuarantees', colorMode);
      if (text !== 16) await setBrowserText(page, text);
      const hint = page.locator('.navbar__search [class*="searchHintContainer_"]');
      // The hint is drawn on hydration, so a check that it is hidden waits for its text.
      await expect(hint).toHaveText('ctrlK');
      if (!shown) {
        await expect(hint).toBeHidden();
        return;
      }
      const placeholderEnd = await page.locator('.navbar__search-input').evaluate((el: HTMLInputElement) => {
        const style = getComputedStyle(el);
        const context = document.createElement('canvas').getContext('2d')!;
        context.font = `${style.fontWeight} ${style.fontSize} ${style.fontFamily}`;
        const start = el.getBoundingClientRect().left + parseFloat(style.borderLeftWidth) + parseFloat(style.paddingLeft);
        return start + context.measureText(el.placeholder).width;
      });
      expect((await box(hint)).x).toBeGreaterThanOrEqual(placeholderEnd);
    });
  }
});

for (const width of [320, 390, 576]) {
  test(`the header's parts stay apart at 200% text and ${width}px, with Menu at the right edge`, async ({page, colorMode}) => {
    await page.setViewportSize({width, height: 844});
    await gotoRoute(page, 'deliveryGuarantees', colorMode);
    await setBrowserText(page, 32);
    const header = page.locator('.navbar__inner');
    const parts = [
      await box(header.locator('.navbar__logo')),
      await box(header.locator('.navbar__search-input')),
      await box(header.locator('.site-nav__menu')),
    ];
    for (const [i, a] of parts.entries()) {
      for (const b of parts.slice(i + 1)) {
        const apart = a.x + a.width <= b.x || b.x + b.width <= a.x || a.y + a.height <= b.y || b.y + b.height <= a.y;
        expect(apart, JSON.stringify([a, b])).toBe(true);
      }
    }
    const menu = parts[2];
    const inner = await header.evaluate((el) => el.getBoundingClientRect().right - parseFloat(getComputedStyle(el).paddingRight));
    expect(menu.x + menu.width).toBeCloseTo(inner, 0);
    const bar = await box(page.locator('.navbar'));
    for (const part of parts) expect(part.y + part.height).toBeLessThanOrEqual(bar.y + bar.height);
  });
}

for (const width of [997, 1280]) {
  test(`the header's parts stay apart at 200% text and ${width}px`, async ({page, colorMode}) => {
    await page.setViewportSize({width, height: 900});
    await gotoRoute(page, 'connectors', colorMode);
    await setBrowserText(page, 32);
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
