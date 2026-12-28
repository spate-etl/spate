import type {Page} from '@playwright/test';

import {CONNECTORS, readyIn, statusOf} from '../../../src/data/connectors';
import {readManifest} from '../../../src/data/manifest';
import {expect, test} from '../fixtures';
import {expectNoAxeViolations} from '../helpers/axe';
import {gotoRoute} from '../helpers/navigate';
import {ROUTES, VIEWPORTS} from '../helpers/routes';

const {version} = readManifest();
const count = (...statuses: string[]) => CONNECTORS.filter((c) => statuses.includes(statusOf(c, version))).length;

const entries = (page: Page) => page.locator('.connectors section li').filter({visible: true});
const search = (page: Page) => page.getByRole('searchbox', {name: 'Search connectors'});
const result = (page: Page) => page.locator('.connectors').getByRole('status');
const more = (page: Page) => page.getByRole('button', {name: /^Show \d+ more$/});

test('ready and planned connectors show first, with nothing offered to reveal', async ({page, colorMode}) => {
  await gotoRoute(page, 'connectors', colorMode);
  await expect(entries(page)).toHaveCount(count('ready', 'planned'));
  await expect(entries(page).filter({hasText: 'Open to proposals'})).toHaveCount(0);
  await expect(more(page)).toHaveCount(0);
});

test('a search finds a broker named in a description', async ({page, colorMode}) => {
  await gotoRoute(page, 'connectors', colorMode);
  await search(page).fill('confluent');
  await expect(entries(page).getByRole('heading')).toHaveText(['Kafka', 'Kafka']);
  await expect(page.getByRole('heading', {name: 'Formats'})).toBeHidden();
});

for (const [query, name] of [['amazon s3', 'S3'], ['sqs feed', 'Amazon SQS'], ['change data capture', 'PostgreSQL']]) {
  test(`a search for "${query}" finds ${name}`, async ({page, colorMode}) => {
    await gotoRoute(page, 'connectors', colorMode);
    await page.getByRole('checkbox', {name: /^Open to proposals/}).check();
    await search(page).fill(query);
    await expect(entries(page).getByRole('heading', {name, exact: true})).toBeVisible();
  });
}

test('a search says what it hides, and showing it keeps the focus', async ({page, colorMode}) => {
  await gotoRoute(page, 'connectors', colorMode);
  await search(page).fill('redis');
  await expect(entries(page)).toHaveCount(0);
  await expect(result(page)).toHaveText(/^0 connectors found\. Hidden: \d+ open to proposals$/);
  await more(page).click();
  await expect(entries(page).filter({hasText: 'Redis Streams'})).not.toHaveCount(0);
  await expect(more(page)).toHaveCount(0);
  await expect(result(page)).toBeFocused();
});

test('a checkbox shows and hides its status', async ({page, colorMode}) => {
  await gotoRoute(page, 'connectors', colorMode);
  await page.getByRole('checkbox', {name: /^Open to proposals/}).check();
  await expect(entries(page)).toHaveCount(CONNECTORS.length);
  await page.getByRole('checkbox', {name: /^Planned/}).uncheck();
  await expect(entries(page)).toHaveCount(count('ready', 'open'));
});

test('the keyboard reaches the search, each filter, the button and an entry', async ({page, colorMode, browserName}) => {
  test.skip(browserName === 'webkit', 'Tab skips links in WebKit unless the system setting is on');
  await gotoRoute(page, 'connectors', colorMode);
  await search(page).focus();
  await page.keyboard.type('kafka');
  for (const name of [/^Ready/, /^Planned/, /^Open to proposals/]) {
    await page.keyboard.press('Tab');
    await expect(page.getByRole('checkbox', {name})).toBeFocused();
  }
  await page.keyboard.press('Tab');
  await expect(more(page)).toBeFocused();
  await page.keyboard.press('Enter');
  await page.keyboard.press('Tab');
  await expect(page.getByRole('link', {name: 'Docs: Kafka, source'})).toBeFocused();
});

test('the header marks the section the reader is in', async ({page, colorMode}) => {
  await page.setViewportSize(VIEWPORTS.desktop);
  await gotoRoute(page, 'connectors', colorMode);
  const current = page.locator('.site-nav__links [aria-current]');
  await expect(current).toHaveText('Connectors');
  await expect(current).toHaveCSS('text-decoration-line', 'underline');
});

test('the homepage links every ready connector to its documentation', async ({page, colorMode}) => {
  await gotoRoute(page, 'home', colorMode);
  const links = page.locator('#connectors td:nth-child(2) a');
  const docs = await links.evaluateAll((all) => all.map((a) => a.getAttribute('href')));
  expect(docs.sort()).toEqual(readyIn(version).map((c) => c.docs).sort());
});

test('open connectors stay hidden while the scripts load', async ({page}) => {
  await page.route('**/assets/js/**', (route) => route.abort());
  await page.goto(ROUTES.connectors);
  await expect(entries(page)).toHaveCount(count('ready', 'planned'));
});

test.describe('without JavaScript', () => {
  test.use({javaScriptEnabled: false});

  test('every connector is listed and no control shows', async ({page}) => {
    await page.goto(ROUTES.connectors);
    await expect(entries(page)).toHaveCount(CONNECTORS.length);
    await expect(search(page)).toBeHidden();
    await expect(page.getByRole('checkbox').filter({visible: true})).toHaveCount(0);
  });
});

for (const mode of ['light', 'dark'] as const) {
  for (const viewport of ['desktop', 'phone'] as const) {
    test.describe(`${viewport}, color mode: ${mode}`, () => {
      test.use({colorMode: mode, viewport: VIEWPORTS[viewport]});

      test('the page has no WCAG violations with everything shown and a search on', async ({page}, testInfo) => {
        await gotoRoute(page, 'connectors', mode);
        await page.getByRole('checkbox', {name: /^Open to proposals/}).check();
        await expectNoAxeViolations(page, testInfo);
        await page.getByRole('checkbox', {name: /^Open to proposals/}).uncheck();
        await search(page).fill('kafka');
        await expect(more(page)).toBeVisible();
        await expectNoAxeViolations(page, testInfo);
      });
    });
  }
}
