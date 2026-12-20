import type { BatchWorkNode } from "../../../../domain/types";
import { isStopConfirmed } from "./isStopConfirmed.ts";

/**
 * The notice line shown beside a node, or "" when there is none.
 *
 * @param node - the node
 */
export function batchNodeNotice(node: Pick<BatchWorkNode, "noticeSelected" | "noticeState" | "state">): string {
  // The wire's noticeState is the persisted terminal state ('completed') for
  // a selected notice; mock frames also use the legacy 'pending' literal.
  if (node.noticeSelected && (node.noticeState === "pending" || node.noticeState === "completed")) {
    return "Delayed notice";
  }
  if (!node.noticeSelected && isStopConfirmed(node)) return "Notice suppressed";
  return "";
}
