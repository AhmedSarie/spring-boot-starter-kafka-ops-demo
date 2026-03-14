import { test, expect } from '@playwright/test';

test('DLT drain — payments retry topic', async ({ page }) => {
  await page.goto('/kafka-ops/index.html');
  await page.waitForSelector('.sidebar-nav .consumer-item');
  await page.waitForTimeout(1000);

  // Click payments to expand group (shows DLT + retry sub-topics)
  const payments = page.locator('.consumer-item .consumer-item-label', { hasText: /^payments$/ });
  await payments.click();
  await page.waitForTimeout(800);

  // Click retry topic — group stays expanded (auto-expand for active child)
  const retry = page.locator('.consumer-item .consumer-item-label', { hasText: 'payments.demo-app.retry' });
  await retry.click();
  await page.waitForTimeout(800);

  // Browse retry — should be empty
  await page.click('button:has-text("Browse messages")');
  await page.waitForTimeout(1500);

  // Drain button should be visible in the sidebar (group is expanded because retry is active)
  const drainBtn = page.locator('.btn-drain-dlt');
  await expect(drainBtn).toBeVisible({ timeout: 5000 });
  await drainBtn.click();
  await page.waitForTimeout(800);

  // Confirm drain in modal
  const confirmBtn = page.getByRole('button', { name: 'Drain' }).last();
  await confirmBtn.click();
  await page.waitForTimeout(2000);

  // Click retry topic again to see routed messages
  await retry.click();
  await page.waitForTimeout(800);

  // Browse retry — should now have routed messages
  await page.click('button:has-text("Browse messages")');
  await page.waitForTimeout(1500);

  // Scroll sidebar to bottom and visually highlight footer metadata
  const footer = page.locator('.sidebar-footer');
  await footer.scrollIntoViewIfNeeded();
  await page.waitForTimeout(500);
  await page.evaluate(() => {
    const el = document.querySelector('.sidebar-footer');
    if (el) {
      (el as HTMLElement).style.outline = '2px solid #a78bfa';
      (el as HTMLElement).style.outlineOffset = '2px';
      (el as HTMLElement).style.borderRadius = '0.375rem';
      (el as HTMLElement).style.transition = 'outline 0.3s ease';
    }
  });
  await page.waitForTimeout(2500);
});
