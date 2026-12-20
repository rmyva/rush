import type { BatchQuestion } from "../../../domain/types";

/**
 * Whether the answer form is offered: the node must carry an actionable
 * question AND the last applied snapshot must have been complete. A prior
 * hop (actionable false) sees the question but no form.
 *
 * @param question - the node's question, if any
 * @param complete - the complete flag of the last applied snapshot
 */
export function questionOffered(question: BatchQuestion | undefined, complete: boolean): boolean {
  return complete && !!question && question.actionable;
}
