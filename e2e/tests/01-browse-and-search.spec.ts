import { test, expect } from '@playwright/test';

test('Browse & search — inventory topic', async ({ page }) => {
  await page.goto('/kafka-ops/index.html');
  await page.waitForSelector('.sidebar-nav .consumer-item');
  await page.waitForTimeout(1500);

  // Click inventory topic (no sub-topics — simple consumer)
  const inventory = page.locator('.consumer-item', { hasText: 'inventory' });
  await inventory.click();
  await page.waitForTimeout(1500);

  // Highlight metadata badges (Key: String, Value: Avro)
  const badges = page.locator('.topic-meta-badges');
  await expect(badges).toBeVisible();
  await page.waitForTimeout(1500);

  // Click Browse messages
  await page.click('button:has-text("Browse messages")');
  await page.waitForSelector('.browse-table tbody tr');
  await page.waitForTimeout(1500);

  // Type SKU-LAPTOP in filter
  const filter = page.locator('.browse-filter-input');
  await filter.click();
  await filter.pressSequentially('SKU-LAPTOP', { delay: 80 });
  await page.waitForTimeout(1500);

  // Click on a filtered row to expand and show message details
  const firstRow = page.locator('.browse-table tbody tr.browse-row').first();
  await firstRow.click();
  await page.waitForTimeout(2500);
});
