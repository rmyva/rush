import { test, expect } from "@playwright/test";
import { setupMockWS } from "./helpers";
import { sendMockWSMessage } from "./helpers";
import { waitForWSSend } from "./helpers";
import { makeSession } from "./helpers";
import { makeConfig } from "./helpers";
import { fulfillAuthOk } from "./helpers";
import { clearWSSent } from "./helpers";

test.beforeEach(async ({ page }) => {
  await setupMockWS(page);
  await page.route("/auth/check", fulfillAuthOk);
});
/** Opens the control session with its config injected. */
async function select(page: import("@playwright/test").Page) {
  await page.goto("/");
  await sendMockWSMessage(page, {
    type: "sessions_list",
    payload: [makeSession({ ID: "control-ui", Title: "Control UI" })],
  });
  await sendMockWSMessage(page, { type: "config", payload: makeConfig() });
  await page.getByText("Control UI").first().click();
}
/** Builds a running batch root owned by the given session. */
function mkRoot(rootID: string, ownerSessionID: string, nodes: object[]) {
  return {
    rootID,
    ownerSessionID,
    toolCallID: "",
    kind: "batch",
    taskKind: "",
    state: "running",
    cause: "",
    startedAt: 1,
    host: "alive",
    complete: true,
    counts: {
      pending: 0,
      starting: 0,
      running: 1,
      cancelling: 0,
      completed: 0,
      failed: 0,
      cancelled: 0,
      timed_out: 0,
      interrupted: 0,
      skipped: 0,
      active: 1,
    },
    delivery: { selected: 0, pending: 0, delivered: 0 },
    nodes,
  };
}
/** The batch-work tree payload with a parent task and a child batch root. */
function treePayload() {
  const node = { nodeID: "parent-task", parentID: "", kind: "task", taskKind: "parent task", toolCallID: "t", state: "running", cause: "", ordinal: 0, depth: 0, childSessionID: "child", host: "alive", outcomeCode: "", outcomeSummary: "", outcomeRef: "", noticeSelected: false };
  const child = { ...node, nodeID: "leaf", taskKind: "leaf task", childSessionID: "", heldQuestion: "Approve?", itemID: "diagnose", needs: ["check"], if: "failure()", decisionReason: "condition_false" };
  const addNode = { ...node, nodeID: "add-node", taskKind: "", kind: "batch", childSessionID: "" };
  return {
    v: 1,
    sessionID: "control-ui",
    complete: true,
    completions: [],
    roots: [mkRoot("root", "control-ui", [node]), mkRoot("child-root", "child", [child, addNode])],
  };
}
/** Opens the session, answers its batch-work request and shows the Batches tab. */
async function enterTree(page: import("@playwright/test").Page) {
  await select(page);
  const request = await waitForWSSend(page, "get_session_batch_work");
  await sendMockWSMessage(page, { type: "session_batch_work", id: request.id, payload: treePayload() });
  await page.getByTestId("live-work-tab-batches").click();
}

test("nested node controls carry its owning session and root; stop acceptance remains pending", async ({ page }) => {
  await enterTree(page);
  const node = page.locator('[data-batch-node="leaf"]');
  await node.getByRole("button", { name: "Stop leaf" }).click();
  const sent = await waitForWSSend(page, "batch_stop");
  expect(sent.payload).toMatchObject({ sessionID: "child", rootID: "child-root", nodeID: "leaf" });
  await sendMockWSMessage(page, { type: "batch_control_result", id: sent.id, payload: { sessionID: "child", rootID: "child-root", nodeID: "leaf", action: "batch_stop", result: "applied", ok: true, answerCode: "accepted" } });
  const statusReq = await waitForWSSend(page, "batch_status");
  await sendMockWSMessage(page, { type: "session_batch_work", id: statusReq.id, payload: treePayload() });
  await expect(node.getByRole("status")).toContainText(/accepted/i);
  await expect(node.getByTestId("batch-state")).toHaveText("running");
  await expect(node).toContainText("ID: diagnose");
  await expect(node).toContainText("Needs: check");
  await expect(node).toContainText("If: failure()");
  await expect(node).toContainText("Decision: condition_false");
});

/**
 * W258 partial-webmeta revert check.
 *
 * Reverting the partial-merge preservation in mergeNode/mergeRoots
 * (web/src/state/runtime/BatchWorkCarburetor.ts) — i.e. replacing the
 * omitted-field retention with wholesale replacement of the prior node by
 * the incoming one — must make the FIRST failing assertion be the first
 * `toContainText` below (the "ID: diagnose" check immediately after the
 * partial snapshot).
 */
test("partial snapshots keep omitted logic metadata; complete ones clear it", async ({ page }) => {
  await enterTree(page);
  const node = page.locator('[data-batch-node="leaf"]');
  // Complete snapshot already rendered the fields (treePayload's leaf).

  // Partial, same-node snapshot omitting itemID/needs/if/decisionReason.
  const partial = treePayload();
  partial.complete = false;
  const leaf = partial.roots[1].nodes[0];
  delete (leaf as Record<string, unknown>).itemID;
  delete (leaf as Record<string, unknown>).needs;
  delete (leaf as Record<string, unknown>).if;
  delete (leaf as Record<string, unknown>).decisionReason;
  (leaf as Record<string, unknown>).outcomeSummary = "partial applied";
  await sendMockWSMessage(page, { type: "session_batch_work", payload: partial });

  // The partial frame really replaced the node (a visible field it carries); omitted fields keep their values.
  await expect(node).toContainText("partial applied");
  await expect(node).toContainText("ID: diagnose");
  await expect(node).toContainText("Needs: check");
  await expect(node).toContainText("If: failure()");

  // A COMPLETE snapshot without the fields clears them (exact replacement).
  const cleared = treePayload();
  const clearLeaf = cleared.roots[1].nodes[0];
  delete (clearLeaf as Record<string, unknown>).itemID;
  delete (clearLeaf as Record<string, unknown>).needs;
  delete (clearLeaf as Record<string, unknown>).if;
  delete (clearLeaf as Record<string, unknown>).decisionReason;
  await sendMockWSMessage(page, { type: "session_batch_work", payload: cleared });
  await expect(node).not.toContainText("ID: diagnose");
  await expect(node).not.toContainText("Needs: check");
  await expect(node).not.toContainText("If: failure()");
  await expect(node).not.toContainText("Decision: condition_false");

  // A new decisionReason on the incoming snapshot wins, and survives a
  // subsequent partial omission.
  const readd = treePayload();
  const readdLeaf = readd.roots[1].nodes[0];
  (readdLeaf as Record<string, unknown>).decisionReason = "gate_opened";
  delete (readdLeaf as Record<string, unknown>).itemID;
  delete (readdLeaf as Record<string, unknown>).needs;
  delete (readdLeaf as Record<string, unknown>).if;
  await sendMockWSMessage(page, { type: "session_batch_work", payload: readd });
  await expect(node).toContainText("Decision: gate_opened");
  const again = treePayload();
  again.complete = false;
  const againLeaf = again.roots[1].nodes[0];
  delete (againLeaf as Record<string, unknown>).decisionReason;
  (againLeaf as Record<string, unknown>).outcomeSummary = "second partial applied";
  await sendMockWSMessage(page, { type: "session_batch_work", payload: again });
  await expect(node).toContainText("second partial applied");
  await expect(node).toContainText("Decision: gate_opened");
});

/**
 * Builds a batch_control_result payload for the leaf answer.
 *
 * @param result - the result string
 * @param ok - the ok flag
 */
function answerResult(result: string, ok: boolean) {
  return { sessionID: "child", rootID: "child-root", nodeID: "leaf", action: "batch_answer", result, ok };
}

/** Browser-side: the types of all frames the page has sent. */
function readSentTypes() {
  const types: string[] = [];
  for (const frame of (window as unknown as { __wsSent: { type: string }[] }).__wsSent) {
    types.push(frame.type);
  }
  return types;
}

test("queued stop (no owner acknowledgement yet) stays pending, not accepted", async ({ page }) => {
  await enterTree(page);
  const node = page.locator('[data-batch-node="leaf"]');
  await node.getByRole("button", { name: "Stop leaf" }).click();
  const sent = await waitForWSSend(page, "batch_stop");
  await sendMockWSMessage(page, { type: "batch_control_result", id: sent.id, payload: { sessionID: "child", rootID: "child-root", nodeID: "leaf", action: "batch_stop", result: "queued", ok: true } });
  const statusReq = await waitForWSSend(page, "batch_status");
  await sendMockWSMessage(page, { type: "session_batch_work", id: statusReq.id, payload: treePayload() });
  await expect(node.getByRole("status")).toContainText("Stop pending owner acknowledgement");
  await expect(node.getByTestId("batch-state")).toHaveText("running");
});

test("output/add refusals are visible and Add sends only submitted valid JSON", async ({ page }) => {
  await enterTree(page);
  const node = page.locator('[data-batch-node="leaf"]');
  await node.getByRole("button", { name: "Output" }).click();
  let sent = await waitForWSSend(page, "batch_output");
  await sendMockWSMessage(page, { type: "batch_control_result", id: sent.id, payload: { sessionID: "child", rootID: "child-root", nodeID: "leaf", action: "batch_output", result: "output unavailable", ok: false } });
  await expect(node.getByRole("status")).toContainText("Refused: output unavailable");
  const addNode = page.locator('[data-batch-node="add-node"]');
  const input = addNode.getByRole("textbox", { name: "Items to add under add-node" });
  await input.fill("not json");
  await addNode.getByRole("button", { name: "Add", exact: true }).click();
  await expect(addNode.getByRole("status")).toContainText("JSON");
  const sentTypes = await page.evaluate(readSentTypes);
  expect(sentTypes).not.toContain("batch_add");
  await input.fill('[{"task":{"kind":"controlled","payload":{"tool":"view","input":{"file_path":"README.md"}},"id":"report","needs":["check"],"if":"success()"}}]');
  await addNode.getByRole("button", { name: "Add", exact: true }).click();
  sent = await waitForWSSend(page, "batch_add");
  expect(sent.payload).toMatchObject({
    sessionID: "child",
    rootID: "child-root",
    nodeID: "add-node",
    items: [{ task: { kind: "controlled", id: "report", needs: ["check"], if: "success()" } }],
  });
  await sendMockWSMessage(page, { type: "batch_control_result", id: sent.id, payload: { sessionID: "child", rootID: "child-root", nodeID: "add-node", action: "batch_add", result: "unsupported", ok: false } });
  await expect(addNode.getByRole("status")).toContainText("Refused: unsupported");
});

test("drain has independent busy state and refusal notice", async ({ page }) => {
  await enterTree(page);
  await page.getByRole("button", { name: "Drain" }).click();
  const sent = await waitForWSSend(page, "batch_drain");
  await expect(page.getByRole("button", { name: "Draining…" })).toBeDisabled();
  await sendMockWSMessage(page, {
    type: "batch_control_result",
    id: sent.id,
    payload: { sessionID: "control-ui", action: "batch_drain", result: "not supported", ok: false },
  });
  await expect(page.getByTestId("batch-tree-message")).toContainText("Refused: not supported");
  await expect(page.getByRole("button", { name: "Drain" })).toBeEnabled();
});

// ── WEB-Q-1: exact question answering on a batch node ────────────────────────

/** The leaf node's exact question as the snapshot wire carries it. */
function leafQuestion(token = "11", sequence = "3", routeRevision = "7") {
  return {
    rootID: "child-root",
    nodeID: "leaf",
    token,
    sequence,
    routeRevision,
    phase: "waiting_for_answer",
    question: "Which port?",
    options: ["8080", "9090"],
    deadline: 1900000000,
    actionable: true,
  };
}

/** The batch tree with an exact question on the leaf. */
function questionPayload(token?: string, sequence?: string, routeRevision?: string) {
  const payload = treePayload() as ReturnType<typeof treePayload> & { complete?: boolean };
  const leaf = payload.roots[1].nodes[0] as Record<string, unknown>;
  delete leaf.heldQuestion;
  leaf.question = leafQuestion(token, sequence, routeRevision);
  return payload;
}

/** Opens the tree with a waiting question on the leaf node. */
async function enterQuestionTree(page: import("@playwright/test").Page, token?: string) {
  await select(page);
  const request = await waitForWSSend(page, "get_session_batch_work");
  await sendMockWSMessage(page, { type: "session_batch_work", id: request.id, payload: questionPayload(token) });
  await page.getByTestId("live-work-tab-batches").click();
  return page.locator('[data-batch-node="leaf"]');
}

test("Batches tab keeps one status poll when a live agent and an answer delivery both need it", async ({ page }) => {
  await select(page);
  const request = await waitForWSSend(page, "get_session_batch_work");
  const payload = questionPayload();
  const parent = payload.roots[0].nodes[0] as Record<string, unknown>;
  parent.taskKind = "agent";
  const leaf = payload.roots[1].nodes[0] as Record<string, unknown>;
  (leaf.question as Record<string, unknown>).phase = "answered";
  await sendMockWSMessage(page, { type: "session_batch_work", id: request.id, payload });
  await page.getByTestId("live-work-tab-batches").click();
  await waitForWSSend(page, "batch_status");
  // Ticks come every 2 s. From the first one this window holds exactly one more
  // per poll owner, so one owner sends 2 frames and two owners send 4.
  await page.waitForTimeout(3000);
  const polls = await page.evaluate<number>("window.__wsSent.filter((frame) => frame.type === 'batch_status').length");
  expect(polls).toBe(2);
});

test("WEB-Q-1 question form renders and submit sends the exact displayed batch_answer payload", async ({ page }) => {
  const node = await enterQuestionTree(page);
  const form = node.getByTestId("batch-question");
  await expect(form).toContainText("Which port?");
  await expect(form).toContainText("Waiting");
  // A newer snapshot arrives while the form is displayed: the draft keeps
  // the binding of the snapshot shown when the form appeared.
  await sendMockWSMessage(page, { type: "session_batch_work", payload: questionPayload("12", "4", "8") });
  await expect(form).toContainText("Which port?");
  await form.getByRole("textbox", { name: "Answer for leaf" }).fill("8080");
  await form.getByRole("button", { name: "Answer" }).click();
  const sent = await waitForWSSend(page, "batch_answer");
  expect(sent.payload).toEqual({
    sessionID: "child",
    rootID: "child-root",
    nodeID: "leaf",
    token: 11,
    sequence: 3,
    routeRevision: 7,
    text: "8080",
  });
  await sendMockWSMessage(page, {
    type: "batch_control_result",
    id: sent.id,
    payload: answerResult("saved", true),
  });
  const sentTypes = await page.evaluate(readSentTypes);
  expect(sentTypes).not.toContain("send_message");
  expect(await page.evaluate(webStorageCounts)).toEqual({ local: 0, session: 0 });
  expect(await page.context().cookies()).toEqual([]);
});

test("WEB-Q-1 stale reply requests a status refresh and rebinds to the new question", async ({ page }) => {
  const node = await enterQuestionTree(page);
  const form = node.getByTestId("batch-question");
  await form.getByRole("textbox", { name: "Answer for leaf" }).fill("8080");
  await form.getByRole("button", { name: "Answer" }).click();
  const sent = await waitForWSSend(page, "batch_answer");
  await sendMockWSMessage(page, {
    type: "batch_control_result",
    id: sent.id,
    payload: answerResult("stale", false),
  });
  const statusReq = await waitForWSSend(page, "batch_status");
  // The refresh must rebind to the NEWER snapshot's question, not the stale one.
  await sendMockWSMessage(page, {
    type: "session_batch_work",
    id: statusReq.id,
    payload: questionPayload("12", "4", "8"),
  });
  const again = form.getByRole("textbox", { name: "Answer for leaf" });
  await expect(again).toHaveValue("");
  await again.fill("9090");
  await form.getByRole("button", { name: "Answer" }).click();
  const resent = await waitForWSSend(page, "batch_answer");
  expect(resent.payload).toMatchObject({ token: 12, sequence: 4, routeRevision: 8, text: "9090" });
});

test("WEB-Q-1 a partial snapshot (complete:false) shows the question but no form", async ({ page }) => {
  await select(page);
  const request = await waitForWSSend(page, "get_session_batch_work");
  const partial = questionPayload();
  partial.complete = false;
  (partial.roots[1] as Record<string, unknown>).complete = false;
  await sendMockWSMessage(page, { type: "session_batch_work", id: request.id, payload: partial });
  await page.getByTestId("live-work-tab-batches").click();
  const node = page.locator('[data-batch-node="leaf"]');
  await expect(node.getByTestId("batch-question")).toContainText("Which port?");
  await expect(node.getByRole("textbox", { name: "Answer for leaf" })).toHaveCount(0);
  await expect(node.getByRole("button", { name: "Answer" })).toHaveCount(0);
});

test("WEB-Q-1 a legacy heldQuestion node keeps text-only rendering with no form", async ({ page }) => {
  await enterTree(page);
  const node = page.locator('[data-batch-node="leaf"]');
  await expect(node.getByTestId("held-question")).toContainText("Approve?");
  await expect(node.getByRole("textbox", { name: "Answer for leaf" })).toHaveCount(0);
  await expect(node.getByRole("button", { name: "Answer" })).toHaveCount(0);
  const sentTypes = await page.evaluate(readSentTypes);
  expect(sentTypes).not.toContain("batch_answer");
});

/** Browser-side: the localStorage and sessionStorage item counts. */
function webStorageCounts() {
  return { local: localStorage.length, session: sessionStorage.length };
}

/** Browser-side: how many batch_answer frames the page has sent. */
function countAnswerFrames() {
  const sent = (window as unknown as { __wsSent: { type: string }[] }).__wsSent;
  let n = 0;
  for (const frame of sent) if (frame.type === "batch_answer") n++;
  return n;
}

test("WEB-Q-1 double click on Answer sends at most one batch_answer frame", async ({ page }) => {
  const node = await enterQuestionTree(page);
  const form = node.getByTestId("batch-question");
  await form.getByRole("textbox", { name: "Answer for leaf" }).fill("8080");
  const button = form.getByRole("button", { name: "Answer" });
  await button.click();
  await button.click({ force: true });
  await waitForWSSend(page, "batch_answer");
  await page.waitForTimeout(50);
  const frames = await page.evaluate(countAnswerFrames);
  expect(frames).toBe(1);
  const sentTypes = await page.evaluate(readSentTypes);
  expect(sentTypes).not.toContain("send_message");
});

test("a live sub-agent step is re-read, and its question is counted on the tab", async ({ page }) => {
  await select(page);
  const request = await waitForWSSend(page, "get_session_batch_work");
  const running = treePayload();
  const step = running.roots[1].nodes[0] as Record<string, unknown>;
  step.taskKind = "agent";
  delete step.heldQuestion;
  await sendMockWSMessage(page, { type: "session_batch_work", id: request.id, payload: running });
  // No push reports that the step parked: the page asks again by itself.
  const poll = await waitForWSSend(page, "batch_status");
  const asking = questionPayload();
  (asking.roots[1].nodes[0] as Record<string, unknown>).taskKind = "agent";
  await sendMockWSMessage(page, { type: "session_batch_work", id: poll.id, payload: asking });
  await expect(page.getByTestId("live-work-question-count")).toHaveText("1 to answer");
  await page.getByTestId("live-work-tab-batches").click();
  await expect(page.getByRole("textbox", { name: "Answer for leaf" })).toBeVisible();
});

// ── Delivery of an accepted answer ───────────────────────────────────────────

const LOST_DETAIL =
  "saved, not delivered: the batch cannot be resumed (its process ended and it was not started as resumable)";

/** The leaf question after an answer was accepted. */
function answeredQuestion(answer: { state: string; delivered: boolean; detail?: string }) {
  return { ...leafQuestion(), phase: answer.delivered ? "consumed" : "answered", actionable: false, answer };
}

/** The batch tree with the accepted answer's status on the leaf. */
function answeredPayload(answer: { state: string; delivered: boolean; detail?: string }) {
  const payload = questionPayload();
  (payload.roots[1].nodes[0] as Record<string, unknown>).question = answeredQuestion(answer);
  return payload;
}

/** A snapshot whose only root ended: the answer is listed on its own. */
function endedPayload(answer: { state: string; delivered: boolean; detail?: string }) {
  const answers = [answeredQuestion(answer)];
  return { v: 1, sessionID: "control-ui", complete: true, completions: [], roots: [], answers };
}

/** Types an answer on the leaf and returns the sent frame. */
async function submitAnswer(page: import("@playwright/test").Page, node: import("@playwright/test").Locator) {
  await node.getByRole("textbox", { name: "Answer for leaf" }).fill("8080");
  await node.getByRole("button", { name: "Answer" }).click();
  return waitForWSSend(page, "batch_answer");
}

test("a saved answer reads Resumed only after the server reports the receipt", async ({ page }) => {
  const node = await enterQuestionTree(page);
  const phase = node.getByTestId("batch-question-phase");
  const sent = await submitAnswer(page, node);
  await sendMockWSMessage(page, { type: "batch_control_result", id: sent.id, payload: answerResult("saved", true) });
  const first = await waitForWSSend(page, "batch_status");
  await expect(phase).toHaveText("Waiting");
  await clearWSSent(page);
  await sendMockWSMessage(page, {
    type: "session_batch_work",
    id: first.id,
    payload: answeredPayload({ state: "accepted", delivered: false }),
  });
  await expect(phase).toHaveText("Saved, waiting to be delivered");
  // Nothing is pushed on consumption: the view asks again by itself.
  const poll = await waitForWSSend(page, "batch_status");
  await sendMockWSMessage(page, {
    type: "session_batch_work",
    id: poll.id,
    payload: answeredPayload({ state: "delivered", delivered: true }),
  });
  await expect(phase).toHaveText("Resumed");
});

test("a stale refusal stays visible after the form is gone", async ({ page }) => {
  const node = await enterQuestionTree(page);
  const sent = await submitAnswer(page, node);
  await sendMockWSMessage(page, { type: "batch_control_result", id: sent.id, payload: answerResult("stale", false) });
  const status = await waitForWSSend(page, "batch_status");
  await sendMockWSMessage(page, {
    type: "session_batch_work",
    id: status.id,
    payload: answeredPayload({ state: "delivered", delivered: true }),
  });
  await expect(node.getByRole("textbox", { name: "Answer for leaf" })).toHaveCount(0);
  await expect(node.locator('[data-batch-node-message="leaf"]')).toContainText("Refused as stale");
});

/** Loads the page on an ended root's lost answer and checks what it shows. */
async function expectLostAnswer(page: import("@playwright/test").Page) {
  await select(page);
  const request = await waitForWSSend(page, "get_session_batch_work");
  await sendMockWSMessage(page, {
    type: "session_batch_work",
    id: request.id,
    payload: endedPayload({ state: "stale", delivered: false, detail: LOST_DETAIL }),
  });
  await page.getByTestId("live-work-tab-batches").click();
  const answer = page.getByTestId("batch-ended-answer");
  await expect(answer.getByTestId("batch-question-phase")).toHaveText("Saved, cannot be delivered");
  await expect(answer.getByTestId("batch-question-detail")).toHaveText(LOST_DETAIL);
  await expect(page.getByRole("textbox", { name: "Answer for leaf" })).toHaveCount(0);
}

test("an ended root still shows a lost answer, also after a reload", async ({ page }) => {
  await expectLostAnswer(page);
  // The second load navigates again: only the server's snapshot brings it back.
  await expectLostAnswer(page);
  expect(await page.evaluate(webStorageCounts)).toEqual({ local: 0, session: 0 });
});

test("a partial snapshot keeps the answers of ended roots", async ({ page }) => {
  await select(page);
  const request = await waitForWSSend(page, "get_session_batch_work");
  await sendMockWSMessage(page, {
    type: "session_batch_work",
    id: request.id,
    payload: endedPayload({ state: "delivered", delivered: true }),
  });
  await page.getByTestId("live-work-tab-batches").click();
  const answer = page.getByTestId("batch-ended-answer");
  await expect(answer).toContainText("Resumed");
  // The second frame also carries a live root, so its arrival is observable.
  const partial = { ...treePayload(), complete: false };
  await sendMockWSMessage(page, { type: "session_batch_work", payload: partial });
  await expect(page.locator('[data-batch-node="leaf"]')).toBeVisible();
  await expect(answer).toContainText("Resumed");
});
