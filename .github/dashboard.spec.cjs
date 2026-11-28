const { test, expect } = require('@playwright/test');

test('dashboard submits a real coordinator job', async ({ page }) => {
  await page.goto('http://127.0.0.1:8787');
  await page.getByRole('heading', { name: 'ForgeML', exact: true }).waitFor();
  await page.getByRole('button', { name: /submit/i }).click();
  await expect(page.getByText('queued', { exact: true }).first()).toBeVisible();
  const response = await page.request.get('http://127.0.0.1:8787/jobs');
  expect((await response.json()).some(job => job.state === 'queued')).toBe(true);
});
