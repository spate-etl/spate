import {expect, type Locator, type Page} from '@playwright/test';

/** Catches a hang while the search index loads, which is several megabytes. */
const INDEX_TIMEOUT = 20_000;

/** The header's search box, with the results under it. */
export const headerSearch = (page: Page): Locator => page.locator('.navbar__search');

/** Types `query` in the header search and waits for its results, or for "No results". Returns the input. */
export async function searchHeader(page: Page, query: string, outcome: 'results' | 'none' = 'results'): Promise<Locator> {
  const input = page.locator('.navbar__search-input');
  await input.focus();
  // The plugin empties the box on hydration, and sets this role once its index has loaded.
  await expect(input).toHaveRole('combobox', {timeout: INDEX_TIMEOUT});
  await input.fill(query);
  if (outcome === 'results') {
    await expect(headerSearch(page).locator('[class*="cursor_"]')).toHaveCount(1);
    await expect(headerSearch(page).getByText('See all results')).toBeVisible();
  } else {
    await expect(headerSearch(page).getByText('No results')).toBeVisible();
  }
  return input;
}
