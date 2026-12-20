import assert from "node:assert/strict";
import { test } from "node:test";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { phaseLabel } from "./batchControl/questionPhaseLabel.ts";
import { questionOffered } from "./batchControl/questionOffered.ts";
import { questionBinding } from "./batchControl/questionBinding.ts";
import { questionAnswerPayload } from "./batchControl/questionAnswerPayload.ts";
import { shouldRefreshOnResult } from "./batchControl/questionShouldRefresh.ts";
import type { BatchQuestion } from "../../domain/types.ts";

// node --test cannot import .tsx (JSX), so the component's contract is
// pinned here through the pure logic it shells over, plus a structural
// read of the component source. The rendered behavior is covered by
// web/tests/batch-controls.spec.ts (WEB-Q-1 tests).

/** Builds a waiting question as the snapshot wire carries it. */
const waiting = (patch: Partial<BatchQuestion> = {}): BatchQuestion => ({
  rootID: "child-root",
  nodeID: "leaf",
  token: "11",
  sequence: "3",
  routeRevision: "7",
  phase: "waiting_for_answer",
  question: "Which port?",
  options: ["8080", "9090"],
  deadline: 1900000000,
  actionable: true,
  ...patch,
});

/** The component source, for structural assertions. */
const componentSource = readFileSync(fileURLToPath(new URL("./BatchQuestionForm.tsx", import.meta.url)), "utf8");

test("the component shells the pure logic and guards its submit", () => {
  assert.match(componentSource, /questionBinding\(this\.props\.question\)/, "binding captured at show time");
  assert.match(componentSource, /if \(this\.state\.busy\) return;/, "at most one frame while in flight");
  assert.match(componentSource, /shouldRefreshOnResult\(result\)/, "stale/unknown verdicts rebind");
  assert.match(componentSource, /questionOffered\(question, complete\)/, "the completeness gate is applied");
  assert.match(componentSource, /phaseLabel\(question\.phase\)/, "the phase label is rendered");
});

test("draft binding survives a newer snapshot: the displayed revision stays", () => {
  const shown = questionBinding(waiting());
  const newer = questionBinding(waiting({ token: "12", routeRevision: "8", sequence: "4" }));
  const payload = questionAnswerPayload(shown, "child", "8080");
  assert.deepEqual(payload, {
    sessionID: "child",
    rootID: "child-root",
    nodeID: "leaf",
    token: 11,
    sequence: 3,
    routeRevision: 7,
    text: "8080",
  });
  assert.notEqual(payload.token, newer.token);
  assert.notEqual(payload.routeRevision, newer.routeRevision);
});

test("completeness gate and phase labels on the render path", () => {
  assert.equal(questionOffered(waiting(), true), true);
  assert.equal(questionOffered(waiting(), false), false, "partial snapshot: no form");
  assert.equal(questionOffered(waiting({ actionable: false }), true), false, "prior hop: no form");
  assert.equal(phaseLabel("waiting_for_answer"), "Waiting");
  assert.equal(phaseLabel("answered"), "Saved, not delivered");
  assert.equal(phaseLabel("consumed"), "Resumed");
  assert.equal(phaseLabel("expired"), "Expired");
  assert.equal(phaseLabel("cancelled"), "Cancelled");
});

test("payload shape carries exactly the displayed ref+revision and text", () => {
  const payload = questionAnswerPayload(questionBinding(waiting()), "child", "8080");
  assert.deepEqual(Object.keys(payload).sort(), [
    "nodeID",
    "rootID",
    "routeRevision",
    "sequence",
    "sessionID",
    "text",
    "token",
  ]);
  assert.equal(shouldRefreshOnResult("stale"), true);
  assert.equal(shouldRefreshOnResult("saved"), false);
});
