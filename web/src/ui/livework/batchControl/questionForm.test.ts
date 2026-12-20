import assert from "node:assert/strict";
import { test } from "node:test";
import { phaseLabel } from "./questionPhaseLabel.ts";
import { questionOffered } from "./questionOffered.ts";
import { questionBinding } from "./questionBinding.ts";
import { questionAnswerPayload } from "./questionAnswerPayload.ts";
import { shouldRefreshOnResult } from "./questionShouldRefresh.ts";
import type { BatchQuestion } from "../../../domain/types.ts";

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

test("labels mirror the Go resume phase constants", () => {
  assert.equal(phaseLabel("waiting_for_answer"), "Waiting");
  assert.equal(phaseLabel("answered"), "Saved, not delivered");
  assert.equal(phaseLabel("consumed"), "Resumed");
  assert.equal(phaseLabel("expired"), "Expired");
  assert.equal(phaseLabel("cancelled"), "Cancelled");
  assert.equal(phaseLabel("aborted"), "");
  assert.equal(phaseLabel(""), "");
});

test("form is offered only for an actionable question on a complete snapshot", () => {
  assert.equal(questionOffered(waiting(), true), true);
  assert.equal(questionOffered(waiting(), false), false);
  assert.equal(questionOffered(waiting({ actionable: false }), true), false);
  assert.equal(questionOffered(undefined, true), false);
});

test("binding captures the displayed snapshot's ref and revision as numbers", () => {
  assert.deepEqual(questionBinding(waiting()), {
    rootID: "child-root",
    nodeID: "leaf",
    token: 11,
    sequence: 3,
    routeRevision: 7,
  });
});

test("binding survives a newer snapshot: the displayed revision stays on the draft", () => {
  const shown = questionBinding(waiting());
  const newer = questionBinding(waiting({ token: "12", routeRevision: "8", sequence: "4" }));
  const payload = questionAnswerPayload(shown, "child", "8080");
  assert.equal(payload.token, 11);
  assert.equal(payload.routeRevision, 7);
  assert.notEqual(payload.routeRevision, newer.routeRevision);
});

test("payload sends exactly the displayed ref+revision plus the draft text", () => {
  const payload = questionAnswerPayload(questionBinding(waiting()), "child", "8080");
  assert.deepEqual(payload, {
    sessionID: "child",
    rootID: "child-root",
    nodeID: "leaf",
    token: 11,
    sequence: 3,
    routeRevision: 7,
    text: "8080",
  });
  assert.deepEqual(Object.keys(payload).sort(), [
    "nodeID",
    "rootID",
    "routeRevision",
    "sequence",
    "sessionID",
    "text",
    "token",
  ]);
});

test("stale and unknown results trigger a status refresh, others do not", () => {
  assert.equal(shouldRefreshOnResult("stale"), true);
  assert.equal(shouldRefreshOnResult("unknown"), true);
  assert.equal(shouldRefreshOnResult("saved"), false);
  assert.equal(shouldRefreshOnResult("replayed"), false);
  assert.equal(shouldRefreshOnResult("denied"), false);
  assert.equal(shouldRefreshOnResult("not_enabled"), false);
});
