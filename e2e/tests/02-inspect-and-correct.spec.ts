import { test, expect } from '@playwright/test';

test('Inspect & correct — shipments DLT', async ({ page }) => {
  await page.goto('/kafka-ops/index.html');
  await page.waitForSelector('.sidebar-nav .consumer-item');
  await page.waitForTimeout(1000);

  // Click shipments topic to expand DLT/retry sub-topics
  const shipments = page.locator('.consumer-item .consumer-item-label', { hasText: /^shipments$/ });
  await shipments.click();
  await page.waitForTimeout(1000);

  // Click on DLT sub-topic
  const dlt = page.locator('.consumer-item .consumer-item-label', { hasText: 'shipments.demo-app.dlt' });
  await dlt.click();
  await page.waitForTimeout(1000);

  // Browse messages
  await page.click('button:has-text("Browse messages")');
  await page.waitForSelector('.browse-table tbody tr');
  await page.waitForTimeout(1000);

  // Filter for the failed shipment
  const filter = page.locator('.browse-filter-input');
  await filter.click();
  await filter.pressSequentially('FAIL-1', { delay: 80 });
  await page.waitForTimeout(1500);

  // Click the filtered row to expand
  const firstRow = page.locator('.browse-table tbody tr.browse-row').first();
  await firstRow.click();
  await page.waitForTimeout(1500);

  // Expand key + highlight (key is visually above headers)
  const keyToggle = page.locator('.headers-toggle', { hasText: 'Key' });
  if (await keyToggle.isVisible()) {
    await keyToggle.click();
    await page.waitForTimeout(500);
    await page.evaluate(() => {
      const toggles = document.querySelectorAll('.headers-toggle');
      for (const t of toggles) {
        if (t.textContent && t.textContent.startsWith('Key')) {
          const container = t.parentElement;
          if (container) {
            container.style.outline = '2px solid #a78bfa';
            container.style.outlineOffset = '4px';
            container.style.borderRadius = '0.375rem';
            container.style.transition = 'outline 0.3s ease';
          }
          break;
        }
      }
    });
    await page.waitForTimeout(2000);
    await page.evaluate(() => {
      const toggles = document.querySelectorAll('.headers-toggle');
      for (const t of toggles) {
        if (t.textContent && t.textContent.startsWith('Key')) {
          const container = t.parentElement;
          if (container) container.style.outline = 'none';
          break;
        }
      }
    });
  }

  // Expand headers + scroll into view + highlight (shows error context right before edit)
  const headersToggle = page.locator('.headers-toggle', { hasText: 'Headers' });
  if (await headersToggle.isVisible()) {
    await headersToggle.click();
    await page.waitForTimeout(300);
    const headersGrid = page.locator('.headers-grid');
    await headersGrid.scrollIntoViewIfNeeded();
    await page.waitForTimeout(300);
    await page.evaluate(() => {
      const el = document.querySelector('.headers-grid');
      if (el) {
        (el as HTMLElement).style.outline = '2px solid #a78bfa';
        (el as HTMLElement).style.outlineOffset = '4px';
        (el as HTMLElement).style.borderRadius = '0.375rem';
        (el as HTMLElement).style.transition = 'outline 0.3s ease';
      }
    });
    await page.waitForTimeout(2000);
    await page.evaluate(() => {
      const el = document.querySelector('.headers-grid');
      if (el) (el as HTMLElement).style.outline = 'none';
    });
  }

  // Pause to let viewer absorb before editing
  await page.waitForTimeout(1500);

  // Click Edit & correct
  await page.click('button:has-text("Edit & correct")');
  await page.waitForSelector('.correction-editor');
  await page.waitForTimeout(1000);

  // Fix the carrier: UNKNOWN_CARRIER → FedEx
  const valueTextarea = page.locator('.correction-textarea');
  const currentValue = await valueTextarea.inputValue();
  const fixedValue = currentValue.replace('UNKNOWN_CARRIER', 'FedEx');
  await valueTextarea.fill(fixedValue);
  await page.waitForTimeout(1000);

  // Send correction — opens diff modal
  await page.click('button:has-text("Send correction")');
  await page.waitForSelector('.diff-modal');
  await page.waitForTimeout(1500);

  // Confirm
  await page.click('.diff-modal-footer button:has-text("Confirm")');
  // Wait for success toast
  await page.waitForSelector('.toast-success', { timeout: 5000 });
  await page.waitForTimeout(2000);
});
