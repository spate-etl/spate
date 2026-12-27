import {expect, test} from '../fixtures';
import type {ColorMode} from '../fixtures';
import {expectNoAxeViolations} from '../helpers/axe';
import {settleColorMode} from '../helpers/navigate';
import {MISSING_ROUTE as MISSING, VIEWPORTS} from '../helpers/routes';

const MODES: ColorMode[] = ['light', 'dark'];

for (const colorMode of MODES) {
  test.describe(`404 page: ${colorMode}`, () => {
    test.use({colorMode, viewport: VIEWPORTS.desktop});

    test('a missing path answers 404 with the status and both ways back', async ({page}) => {
      const response = await page.goto(MISSING);
      expect(response?.status(), `GET ${MISSING}`).toBe(404);
      await settleColorMode(page, colorMode);

      await expect(page.getByRole('heading', {level: 1})).toHaveText('No page at this address.');
      await expect(page.getByRole('link', {name: 'Open documentation'})).toHaveAttribute('href', '/docs/user-guide');
      await expect(page.getByRole('link', {name: 'Go to homepage'})).toHaveAttribute('href', '/');
      await expect(page.locator('.not-found__art')).toHaveAttribute('aria-hidden', 'true');
    });

    test('the header, the footer and the art load their drawings', async ({page}) => {
      await page.goto(MISSING);
      await settleColorMode(page, colorMode);
      for (const name of ['.navbar .navbar__logo img:visible', '.site-footer__wordmark img', '.not-found__art img']) {
        const image = page.locator(name).first();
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

    // Ink on the block is under 4.5:1 in the light theme. The block has two
    // parts, the art and the strip that runs from it to the right edge.
    for (const width of [320, 390, 900, 901, 1505]) {
      test(`the message stays off the block at ${width}px`, async ({page}) => {
        await page.setViewportSize({width, height: 800});
        await page.goto(MISSING);
        await settleColorMode(page, colorMode);
        const {parts, art, strip} = await page.evaluate(() => {
          const rect = (el: Element) => {
            const {left, top, bottom} = el.getBoundingClientRect();
            return {left, top, bottom, right: el.getBoundingClientRect().right};
          };
          const main = document.querySelector('.not-found')!;
          return {
            parts: Array.from(main.querySelectorAll('.not-found__copy > :not(div), .not-found__actions > a')).map(rect),
            art: rect(main.querySelector('.not-found__art')!),
            strip: rect(main).bottom - Number.parseFloat(getComputedStyle(main, '::after').height),
          };
        });
        expect(parts).toHaveLength(4);
        for (const part of parts) {
          expect(part.bottom, 'above the strip').toBeLessThanOrEqual(strip);
          if (width <= 900) expect(part.bottom, 'above the art').toBeLessThanOrEqual(art.top);
          else expect(part.left, 'right of the art').toBeGreaterThanOrEqual(art.right);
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
