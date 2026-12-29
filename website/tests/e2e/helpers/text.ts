import type {Page} from '@playwright/test';

/** Doubles the root size. */
export const doubleText = (page: Page) =>
  page.addStyleTag({content: 'html { font-size: 200% !important; }'});
