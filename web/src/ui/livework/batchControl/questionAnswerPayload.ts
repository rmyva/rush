import type { QuestionBinding } from "./questionBinding";

/**
 * Builds the batch_answer payload: EXACTLY the displayed ref+revision plus
 * the draft text — no extra fields.
 *
 * @param binding - the displayed-snapshot binding
 * @param sessionID - the owning session
 * @param text - the draft answer text
 */
export function questionAnswerPayload(
  binding: QuestionBinding,
  sessionID: string,
  text: string,
): {
  sessionID: string;
  rootID: string;
  nodeID: string;
  token: number;
  sequence: number;
  routeRevision: number;
  text: string;
} {
  return {
    sessionID,
    rootID: binding.rootID,
    nodeID: binding.nodeID,
    token: binding.token,
    sequence: binding.sequence,
    routeRevision: binding.routeRevision,
    text,
  };
}
