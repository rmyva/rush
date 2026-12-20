import type { BatchQuestion } from "../../../domain/types";

/** The question ref+revision the draft binds to, parsed to wire numbers. */
export interface QuestionBinding {
  rootID: string;
  nodeID: string;
  token: number;
  sequence: number;
  routeRevision: number;
}

/**
 * Captures the binding FROM the snapshot displayed when the form was shown.
 * Later snapshots never re-sync an editing draft's binding.
 *
 * @param question - the displayed question
 */
export function questionBinding(question: BatchQuestion): QuestionBinding {
  return {
    rootID: question.rootID,
    nodeID: question.nodeID,
    token: Number(question.token),
    sequence: Number(question.sequence),
    routeRevision: Number(question.routeRevision),
  };
}
