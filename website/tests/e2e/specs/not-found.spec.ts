import {expect, test} from '../fixtures';
import type {ColorMode} from '../fixtures';
import {expectNoAxeViolations} from '../helpers/axe';
import {settleColorMode} from '../helpers/navigate';
import {MISSING_ROUTE as MISSING, VIEWPORTS} from '../helpers/routes';
import {setBrowserText} from '../helpers/text';

const MODES: ColorMode[] = ['light', 'dark'];

/** The page's three drawings, each with the file it takes on each ground. */
const DRAWINGS = [
  {holder: '.navbar .navbar__logo', light: 'wordmark.svg', dark: 'wordmark-dark.svg'},
  {holder: '.site-footer__wordmark', light: 'wordmark.svg', dark: 'wordmark-dark.svg'},
  {holder: '.not-found__art', light: 'not-found.svg', dark: 'not-found-dark.svg'},
];

for (const colorMode of MODES) {
  test.describe(`404 page: ${colorMode}`, () => {
    test.use({colorMode, viewport: VIEWPORTS.desktop});

    test('a missing path answers 404 with the status and both ways back', async ({page}) => {
      const response = await page.goto(MISSING);
      expect(response?.status(), `GET ${MISSING}`).toBe(404);
      await settleColorMode(page, colorMode);

      await expect(page.getByRole('heading', {level: 1})).toHaveText('No page at this address.');
      await expect(page.getByRole('link', {name: 'Open documentation'})).toHaveAttribute('href', '/docs/user');
      await expect(page.getByRole('link', {name: 'Go to homepage'})).toHaveAttribute('href', '/');
      await expect(page.locator('.not-found__art')).toHaveAttribute('aria-hidden', 'true');
    });

    test('the header, the footer and the art load their drawings', async ({page}) => {
      await page.goto(MISSING);
      await settleColorMode(page, colorMode);
      for (const {holder: name} of DRAWINGS) {
        const image = page.locator(`${name} img:visible`);
        await expect.poll(() => image.evaluate((el) => (el as HTMLImageElement).naturalWidth), {message: name}).toBeGreaterThan(0);
        const skew = await image.evaluate((el) => {
          const img = el as HTMLImageElement;
          const {width, height} = img.getBoundingClientRect();
          return width / height / (img.naturalWidth / img.naturalHeight);
        });
        expect(Math.abs(skew - 1), `${name} is off its natural ratio`).toBeLessThan(0.02);
      }
      const logo = (await page.locator('.navbar .navbar__logo img:visible').first().boundingBox())!;
      const header = (await page.locator('.navbar').boundingBox())!;
      expect(logo.y).toBeGreaterThanOrEqual(header.y);
      expect(logo.y + logo.height).toBeLessThanOrEqual(header.y + header.height);
    });

    test('the header, the footer and the art take the drawing for the ground', async ({page, request}) => {
      await page.goto(MISSING);
      await settleColorMode(page, colorMode);
      const [ink, dim, accent] = await page.evaluate(() => {
        const style = getComputedStyle(document.documentElement);
        return ['--spate-ink', '--spate-dim', '--spate-accent'].map((name) => style.getPropertyValue(name).trim());
      });
      for (const {holder, ...file} of DRAWINGS) {
        const image = page.locator(`${holder} img:visible`);
        await expect(image).toHaveAttribute('src', `/img/brand/${file[colorMode]}`);
        const drawing = await (await request.get(`/img/brand/${file[colorMode]}`)).text();
        const fills = [...drawing.matchAll(/fill="([^"]+)"/g)].map((match) => match[1]);
        const fades = [...drawing.matchAll(/<linearGradient id="([^"]+)".*?<\/linearGradient>/g)].map(([gradient, id]) => {
          const stops = [...gradient.matchAll(/stop-color="([^"]+)"/g)].map((match) => match[1]);
          return {fill: `url(#${id})`, from: stops[0], to: stops.at(-1)};
        });
        // The body, the two colored streams, a tail for each stream that joins the body, then the letters.
        const art = holder === '.not-found__art';
        const tails = fades.map(({fill}) => fill);
        expect(fills, holder).toEqual(art ? [ink, dim, accent, ...tails] : [ink, dim, accent, ...tails, ink]);
        expect(fades.map(({from, to}) => [from, to]), `${holder} fades into the body`).toEqual(
          art ? [[dim, ink]] : [[dim, ink], [accent, ink]],
        );
      }
    });

    for (const [width, textSize] of [[320, 1], [390, 1], [900, 1], [901, 1], [901, 2], [1505, 1], [1505, 2], [2560, 1], [5120, 1]]) {
      test(`the art runs off both sides and the message stays clear of it at ${width}px and ${textSize * 100}% text`, async ({page}) => {
        await page.setViewportSize({width, height: 800});
        await page.goto(MISSING);
        await settleColorMode(page, colorMode);
        if (textSize > 1) await setBrowserText(page, 16 * textSize);

        const art = (await page.locator('.not-found__art img:visible').boundingBox())!;
        expect(art.x, 'the left end').toBeLessThanOrEqual(0);
        expect(art.x + art.width, 'the right end').toBeGreaterThanOrEqual(width);
        expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0);

        const bend = art.x + art.width / 2;
        const bar = art.y + art.height * (20 / 28);
        const parts = await page.locator('.not-found__copy > :not(div), .not-found__actions > a').all();
        expect(parts).toHaveLength(4);
        for (const part of parts) {
          const {x, y, width: wide, height} = (await part.boundingBox())!;
          if (width <= 900) {
            expect(y + height, 'above the art').toBeLessThanOrEqual(art.y);
          } else {
            expect(x + wide, 'left of the bend').toBeLessThanOrEqual(bend);
            expect(y + height, 'above the bar').toBeLessThanOrEqual(bar);
          }
        }
      });
    }

    test('has no WCAG violations', async ({page}, testInfo) => {
      await page.goto(MISSING);
      await settleColorMode(page, colorMode);
      await expectNoAxeViolations(page, testInfo);
    });
  });
}

/** The built page holds both grounds' drawings, and the theme's stylesheet hides one until the scripts run. */
test.describe('404 page without scripts', () => {
  test.use({javaScriptEnabled: false});

  test('each drawing shows once', async ({page}) => {
    await page.goto(MISSING);
    for (const {holder} of DRAWINGS) {
      await expect(page.locator(`${holder} img`)).toHaveCount(2);
      await expect(page.locator(`${holder} img:visible`)).toHaveCount(1);
    }
  });
});
