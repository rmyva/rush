import { expect, test } from '@playwright/test';
import type { APIRequestContext, Page } from '@playwright/test';

const controller = 'http://127.0.0.1:60986';

type State = { owner: string; root: string; token: string; children: string[] };

/** Reads the fixture controller's current state. */
async function state(request: APIRequestContext): Promise<State> {
  const r = await request.get(`${controller}/fixture/state`);
  expect(r.ok()).toBeTruthy();
  return r.json() as Promise<State>;
}

/** Resets the fixture and returns the fresh batch root and owner. */
async function setup(request: APIRequestContext) {
  const r = await request.post(`${controller}/fixture/reset`);
  expect(r.ok(), await r.text()).toBeTruthy();
  return r.json() as Promise<{ root: string; owner: string }>;
}

/** Releases one fixture gate by id. */
async function releaseOne(request: APIRequestContext, id: string) {
  const r = await request.post(`${controller}/fixture/release/${encodeURIComponent(id)}`);
  expect(r.status()).toBe(204);
}

/**
 * Seeds ONE exact question on the batch's task leaf; resolves with its
 * root and node ids (POST /fixture/seed-question on the controller).
 */
async function seedQuestionWhenLive(request: APIRequestContext) {
  let out: { root: string; node: string } | null = null;
  await expect
    .poll(
      async () => {
        const r = await request.post(`${controller}/fixture/seed-question`);
        if (!r.ok()) return 0;
        out = (await r.json()) as { root: string; node: string };
        return 1;
      },
      { timeout: 20_000, intervals: [500] },
    )
    .toBe(1);
  return out as { root: string; node: string };
}

/** Race marker: the login form appeared. */
const loginMarker = (): 'login' => 'login';

/** Race marker: the connected shell appeared. */
const shellMarker = (): 'shell' => 'shell';

/** Race marker: neither appeared in time. */
const noMarker = (): 'none' => 'none';

/**
 * After a reload the auth cookie persists, so the app may already be
 * connected: wait for EITHER the password input OR the connected shell.
 */
async function openApp(page: Page, request: APIRequestContext): Promise<State> {
  const s = await state(request);
  await page.goto('/');
  const pw = page.locator('input[type="password"]');
  const sel = page.getByTestId('live-work-tab-tasks');
  const marker = await Promise.any([
    pw.waitFor({ state: 'visible', timeout: 5000 }).then(loginMarker),
    sel.waitFor({ state: 'visible', timeout: 5000 }).then(shellMarker),
  ]).catch(noMarker);
  if (marker === 'login') {
    await pw.fill(s.token);
    await page.getByRole('button', { name: 'Connect' }).click();
  }
  await expect(sel).toBeVisible();
  return s;
}

test('WEB-Q-1 answering the seeded exact question persists across reload', async ({ page, request }) => {
  const batch = await setup(request);
  await openApp(page, request);
  const q = await seedQuestionWhenLive(request);
  expect(q.root).toBe(batch.root);
  await page.getByTestId('live-work-tab-batches').click();
  await page.getByRole('button', { name: 'Refresh status' }).click();
  const node = page.locator(`[data-batch-node="${q.node}"]`);
  const form = node.getByTestId('batch-question');
  await expect(form).toContainText('Which port?');
  await expect(form).toContainText('Waiting');
  await form.getByRole('textbox', { name: `Answer for ${q.node}` }).fill('8080');
  await form.getByRole('button', { name: 'Answer' }).click();
  // The phase label first, then the server's delivery status replaces it.
  const saved = /Saved, (not|waiting to be) delivered/;
  await expect(form).toContainText(saved);
  // The answer survives a full reload: still saved, never delivered.
  await page.reload();
  const fixture = await openApp(page, request);
  await page.getByTestId('live-work-tab-batches').click();
  await expect(node.getByTestId('batch-question')).toContainText(saved);
  // Cleanup: release the parked child gates so the fixture batch can finish.
  await Promise.all(fixture.children.map((id) => releaseOne(request, id)));
});
