import type { BatchQuestion, BatchWorkNode, BatchWorkRoot, BatchWorkSnapshot } from "../../../domain/types";

/**
 * Whether an accepted answer may still be delivered.
 *
 * @param question - a snapshot question, if any
 */
const isAwaiting = (question: BatchQuestion | undefined): boolean => {
  if (!question) return false;
  const { answer } = question;
  return answer ? answer.state === "accepted" && !answer.detail : question.phase === "answered";
};

/**
 * Whether the node's answer may still be delivered.
 *
 * @param node - the node
 */
const nodeAwaits = (node: BatchWorkNode): boolean => isAwaiting(node.question);

/**
 * Whether any node of the root waits for delivery.
 *
 * @param root - the root
 */
const rootAwaits = (root: BatchWorkRoot): boolean => root.nodes.some(nodeAwaits);

/**
 * Whether the snapshot still shows an answer waiting for its receipt. No push
 * reports the consumption to the owner session, so the view re-reads.
 *
 * @param snapshot - the last applied snapshot
 */
export function awaitsDelivery(snapshot: BatchWorkSnapshot | null | undefined): boolean {
  if (!snapshot) return false;
  return snapshot.roots.some(rootAwaits) || (snapshot.answers ?? []).some(isAwaiting);
}
