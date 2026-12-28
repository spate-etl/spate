import type {Page} from '@playwright/test';

/** Doubles the root size, with transitions off so the page has its new layout at once. */
export const doubleText = (page: Page) =>
  page.addStyleTag({content: 'html { font-size: 200% !important; } * { transition: none !important; }'});
