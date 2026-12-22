/**
 * CLI Claude effort controls and message badges. Provider-reported ladders
 * for Codex, StepFun, and Z.AI are covered by provider-catalog-effort.spec.ts.
 */

import { test, expect, type Page } from "@playwright/test";
import { execFileSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { setupMockWS } from "./helpers";
import { sendMockWSMessage } from "./helpers";
import { waitForWSSend } from "./helpers";
import { makeSession } from "./helpers";
import { makeConfig } from "./helpers";
import { fulfillAuthOk } from "./helpers";

// ── Real wire payload generation for effort badge test ───────────────────────────

// Spec files load as ES modules ("type": "module"), where __dirname is
// undefined — derive the repo root from this module's URL instead.
// NB: resolve() is string-path math, so the FIRST ".." cancels the filename,
// then one more per directory: web/tests/reasoning-effort.spec.ts needs
// three ".." to reach the repo root that holds go.mod.
const REPO_ROOT = resolve(fileURLToPath(import.meta.url), "..", "..", "..");

const PROBE_SRC = `package wire

import (
	"encoding/json"
	"testing"

	"github.com/PHPCraftdream/rush/internal/store/message"
)

// TestZZEffortWireProbe marshals a real ToMessageWire conversion and prints
// the exact JSON the browser would receive on a message_created broadcast.
// It FAILS when message.ReasoningEffort does not survive the wire, so the
// Playwright spec consuming its output cannot pass against a wire that
// dropped the field.
func TestZZEffortWireProbe(t *testing.T) {
	m := message.Message{
		ID:              "resp-max",
		Role:            message.Assistant,
		SessionID:       "test-session-reasoning",
		Parts:           []message.ContentPart{message.TextContent{Text: "Response with max effort"}},
		Model:           "cli-claude-opus",
		Provider:        "local-cli",
		ReasoningEffort: "max",
	}
	b, err := json.Marshal(ToMessageWire(m))
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["ReasoningEffort"] != "max" {
		t.Errorf("ReasoningEffort missing from wire JSON: %s", b)
	}
	t.Logf("ZZWIRE:%s", b)
}
`;

/** A message payload produced by the real server wire encoder at max effort. */
function realWireEffortMaxMessage(): Record<string, any> {
  const tmp = mkdtempSync(join(tmpdir(), "rush-effort-wire-"));
  const probePath = join(tmp, "zz_effort_wire_probe_test.go").replace(/\\/g, "/");
  writeFileSync(probePath, PROBE_SRC);
  const overlayPath = join(tmp, "overlay.json");
  writeFileSync(
    overlayPath,
    JSON.stringify({
      Replace: {
        [`${REPO_ROOT.replace(/\\/g, "/")}/internal/serve/server/wire/zz_effort_wire_probe_test.go`]: probePath,
      },
    }),
  );
  let out: string;
  try {
    out = execFileSync(
      "go",
      [
        "test",
        `-overlay=${overlayPath}`,
        "./internal/serve/server/wire/",
        "-run",
        "TestZZEffortWireProbe",
        "-v",
        "-count=1",
      ],
      { cwd: REPO_ROOT, encoding: "utf8", maxBuffer: 32 * 1024 * 1024, timeout: 150_000 },
    );
  } catch (err) {
    const e = err as { stdout?: string; stderr?: string; message?: string };
    throw new Error(
      `go wire probe failed — cannot generate the real message_created payload. ` +
        `Is the Go toolchain available and does internal/serve/server/wire compile?\n` +
        `${e.stdout ?? ""}\n${e.stderr ?? ""}`,
      { cause: err },
    );
  }
  const m = /ZZWIRE:(\{.*\})/.exec(out);
  if (!m) throw new Error(`wire probe produced no ZZWIRE payload line:\n${out}`);
  const payload = JSON.parse(m[1]);
  if (payload.ReasoningEffort !== "max") {
    throw new Error(`wire payload lost ReasoningEffort: ${m[1]}`);
  }
  return payload;
}

test.beforeEach(async ({ page }) => {
  await setupMockWS(page);
  await page.route("/auth/check", fulfillAuthOk);
});

// ── Config factory ────────────────────────────────────────────────────────────

/** Config with CLI Claude models. */
function makeClaudeConfig() {
  return makeConfig({
    models: {
      smart: { Provider: "local-cli", Model: "cli-claude-opus" },
      fast: { Provider: "local-cli", Model: "cli-claude-sonnet" },
    },
    providers: {
      "local-cli": {
        name: "CLI",
        enabled: true,
        type: "cli",
        models: [
          { id: "cli-claude-opus", name: "Claude Opus (CLI)", contextWindow: 1_000_000 },
          { id: "cli-claude-sonnet", name: "Claude Sonnet (CLI)", contextWindow: 1_000_000 },
          { id: "gemini-flash", name: "Gemini Flash", contextWindow: 200_000 },
        ],
      },
    },
  });
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/** Opens the session with the CLI Claude config and waits for an enabled composer. */
async function setup(page: any) {
  await page.goto("/");
  const sessionID = "test-session-reasoning";

  await sendMockWSMessage(page, {
    type: "sessions_list",
    payload: [
      makeSession({
        ID: sessionID,
        Title: "Reasoning Effort Test",
        SmartModelProvider: "local-cli",
        SmartModelID: "cli-claude-opus",
        SmartModelReasoningEffort: "medium",
      }),
    ],
  });
  await sendMockWSMessage(page, { type: "config", payload: makeClaudeConfig() });

  // Wait for chat input to be enabled
  await expect(page.locator('[data-test-id="chat-input-textarea"]')).toBeEnabled({
    timeout: 5000,
  });

  return sessionID;
}

/** Test body: effort controls are visible for CLI Claude models. */
async function effortControlsAreVisible({ page }: { page: Page }) {
  await setup(page);

  // Smart model selector should show effort controls
  await expect(page.locator('[data-test-id="reasoning-effort-smart"]')).toBeVisible();
  await expect(
    page.locator('[data-test-id="reasoning-effort-smart-decrease"]'),
  ).toBeVisible();
  await expect(
    page.locator('[data-test-id="reasoning-effort-smart-label"]'),
  ).toBeVisible();
  await expect(
    page.locator('[data-test-id="reasoning-effort-smart-increase"]'),
  ).toBeVisible();

  // Fast model selector should also show effort controls
  await expect(page.locator('[data-test-id="reasoning-effort-fast"]')).toBeVisible();
}

/** Test body: effort label shows the initial medium value. */
async function effortLabelShowsInitialMedium({ page }: { page: Page }) {
  await setup(page);

  const largeLabel = page.locator('[data-test-id="reasoning-effort-smart-label"]');
  await expect(largeLabel).toHaveText("M");

  const smallLabel = page.locator('[data-test-id="reasoning-effort-fast-label"]');
  await expect(smallLabel).toHaveText("M");
}

/** Test body: the increase button cycles through effort levels. */
async function increaseButtonCyclesEffort({ page }: { page: Page }) {
  await setup(page);

  const label = page.locator('[data-test-id="reasoning-effort-smart-label"]');

  // M (medium) → H (high)
  await page.locator('[data-test-id="reasoning-effort-smart-increase"]').click();
  await expect(label).toHaveText("H");

  // Verify set_session_models was sent
  const sentMsg = await waitForWSSend(page, "set_session_models");
  expect(sentMsg.type).toBe("set_session_models");
  expect(sentMsg.payload.smartModel.reasoning_effort).toBe("high");

  // H (high) → X (xhigh)
  await page.locator('[data-test-id="reasoning-effort-smart-increase"]').click();
  await expect(label).toHaveText("X");

  // X (xhigh) → XX (max)
  await page.locator('[data-test-id="reasoning-effort-smart-increase"]').click();
  await expect(label).toHaveText("XX");

  // XX (max) → L (low)
  await page.locator('[data-test-id="reasoning-effort-smart-increase"]').click();
  await expect(label).toHaveText("L");

  // L (low) → M (medium) - cycle completes
  await page.locator('[data-test-id="reasoning-effort-smart-increase"]').click();
  await expect(label).toHaveText("M");
}

/** Test body: the decrease button cycles through effort levels in reverse. */
async function decreaseButtonCyclesEffortInReverse({ page }: { page: Page }) {
  await setup(page);
  const label = page.locator('[data-test-id="reasoning-effort-smart-label"]');

  // Mirror of the increase test above — same 5-level cycle, reverse order.

  // M (medium) → L (low)
  await page.locator('[data-test-id="reasoning-effort-smart-decrease"]').click();
  await expect(label).toHaveText("L");

  // L (low) → XX (max)
  await page.locator('[data-test-id="reasoning-effort-smart-decrease"]').click();
  await expect(label).toHaveText("XX");

  // XX (max) → X (xhigh)
  await page.locator('[data-test-id="reasoning-effort-smart-decrease"]').click();
  await expect(label).toHaveText("X");

  // X (xhigh) → H (high)
  await page.locator('[data-test-id="reasoning-effort-smart-decrease"]').click();
  await expect(label).toHaveText("H");

  // H (high) → M (medium) - cycle completes
  await page.locator('[data-test-id="reasoning-effort-smart-decrease"]').click();
  await expect(label).toHaveText("M");
}

/** Test body: effort is persisted when the session is reloaded. */
async function effortPersistsAcrossReload({ page }: { page: Page }) {
  await setup(page);
  const sessionID = "test-session-reasoning";

  // Change effort to high
  await page.locator('[data-test-id="reasoning-effort-smart-increase"]').click();
  await expect(
    page.locator('[data-test-id="reasoning-effort-smart-label"]'),
  ).toHaveText("H");

  // Wait for the update to be sent
  await waitForWSSend(page, "set_session_models");

  // Simulate page reload by sending updated session data
  await sendMockWSMessage(page, {
    type: "session_updated",
    payload: makeSession({
      ID: sessionID,
      Title: "Reasoning Effort Test",
      SmartModelProvider: "local-cli",
      SmartModelID: "cli-claude-opus",
      SmartModelReasoningEffort: "high",
    }),
  });

  // Label should still show H after "reload"
  await expect(
    page.locator('[data-test-id="reasoning-effort-smart-label"]'),
  ).toHaveText("H");
}

/** Test body: the effort badge renders from the real server wire payload. */
async function effortBadgeFromRealWirePayload({ page }: { page: Page }) {
  // The Go wire probe compiles internal/serve/server/wire, which takes 20s+ on a warm
  // cache and far longer cold. A numeric 3rd argument to test() is ignored by
  // Playwright, so the budget must be set here or the 30s default applies.
  test.setTimeout(180_000);
  await setup(page);

  // Set effort to xhigh (M → H → X). The real server wire JSON payload below
  // is generated by running ToMessageWire via a Go probe (see
  // realWireEffortMaxMessage) and carries its own independent ReasoningEffort: "max".
  // The badge reflects the message's own field (message.ReasoningEffort via
  // EffortBadge.tsx), not the selector value, so this click sequence only needs
  // to move the selector off the default; it isn't asserting the selector reaches "max".
  await page.locator('[data-test-id="reasoning-effort-smart-increase"]').click();
  await page.locator('[data-test-id="reasoning-effort-smart-increase"]').click();
  await expect(
    page.locator('[data-test-id="reasoning-effort-smart-label"]'),
  ).toHaveText("X");

  // Send a message
  await page.locator('[data-test-id="chat-input-textarea"]').fill("Hello");
  await page.locator('[data-test-id="chat-input-send-button"]').click();

  // Wait for send_message
  await waitForWSSend(page, "send_message");

  // Drive the badge through the REAL server→wire path: the payload below
  // is the actual JSON ToMessageWire emits for a max-effort assistant
  // message, produced by running the Go conversion (see
  // realWireEffortMaxMessage). No field is hand-written here.
  const wirePayload = realWireEffortMaxMessage();
  await sendMockWSMessage(page, {
    type: "message_created",
    payload: wirePayload,
  });

  // Wait for message text to appear
  await expect(page.getByText("Response with max effort")).toBeVisible({ timeout: 3000 });

  // EffortBadge lives inside AssistantHoverActions, which web/src/ui/chat/Message/message/Message.tsx only
  // mounts while the row is hovered ({hovered && <AssistantHoverActions .../>})
  // — not just CSS-hidden, actually unmounted. Hover the row first. Message.tsx in
  // web/src/ui/chat/Message/message/ renders the row as `<div id={`msg-${message.ID}`} className="msg-row" ...>`
  // (NB: not "group/msg" — that class doesn't exist here; other specs
  // referencing it may themselves be stale, out of scope for this test).
  const msgRow = page.locator("#msg-resp-max");
  await msgRow.hover();

  // Check that the model badge shows effort level XX (max).
  // The badge is a small span with the effort letter(s) in brackets next to
  // the model name — EffortBadge.tsx renders `[XX]` for effort === "max"
  // and sets title={`Reasoning effort: ${effort}`} (the raw effort string,
  // not the abbreviated label).
  const effortBadge = msgRow.locator("span[title='Reasoning effort: max']");
  await expect(effortBadge).toBeVisible();
  await expect(effortBadge).toHaveText("[XX]");
}

/** Test body: changing the small model effort works independently. */
async function smallModelEffortIsIndependent({ page }: { page: Page }) {
  await setup(page);

  const largeLabel = page.locator('[data-test-id="reasoning-effort-smart-label"]');
  const smallLabel = page.locator('[data-test-id="reasoning-effort-fast-label"]');

  // Set large to high
  await page.locator('[data-test-id="reasoning-effort-smart-increase"]').click();
  await expect(largeLabel).toHaveText("H");
  await expect(smallLabel).toHaveText("M"); // Fast unchanged

  // Set small to max
  await page.locator('[data-test-id="reasoning-effort-fast-increase"]').click();
  await page.locator('[data-test-id="reasoning-effort-fast-increase"]').click();
  await expect(smallLabel).toHaveText("X");
  await expect(largeLabel).toHaveText("H"); // Smart unchanged
}

test.describe("Reasoning Effort Controls", () => {
  test("effort controls are visible for CLI Claude models", effortControlsAreVisible);

  test("effort label displays correct initial value (M for medium)", effortLabelShowsInitialMedium);

  test("clicking increase button cycles through effort levels", increaseButtonCyclesEffort);

  test("clicking decrease button cycles through effort levels in reverse", decreaseButtonCyclesEffortInReverse);

  test("effort is persisted when session is reloaded", effortPersistsAcrossReload);

  test("effort badge renders from the real server wire payload", effortBadgeFromRealWirePayload);

  test("changing small model effort works independently", smallModelEffortIsIndependent);
});
