import type { TReadonly } from "@react-carburetor/core";
import type { BatchWorkSnapshot } from "../../domain/types";

/**
 * How many questions of the snapshot offer an answer form: actionable ones of a
 * complete snapshot that still wait.
 *
 * @param snapshot - the last applied snapshot
 */
export function countWaitingQuestions(snapshot: TReadonly<BatchWorkSnapshot> | null | undefined): number {
  if (!snapshot?.complete) return 0;
  let count = 0;
  for (const root of snapshot.roots) {
    for (const node of root.nodes) {
      if (node.question?.actionable && node.question.phase === "waiting_for_answer") count++;
    }
  }
  return count;
}
