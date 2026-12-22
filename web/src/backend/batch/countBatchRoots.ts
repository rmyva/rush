import type { TReadonly } from "@react-carburetor/core";
import type { BatchWorkSnapshot } from "../../domain/types";

/**
 * The id of a root.
 *
 * @param root - the root
 */
const idOfRoot = (root: { readonly rootID: string }): string => root.rootID;

/**
 * The number of roots the Batches tab has something to show for: live ones and
 * ended ones with an answered question.
 *
 * @param snapshot - the last applied snapshot
 */
export function countBatchRoots(snapshot: TReadonly<BatchWorkSnapshot> | null | undefined): number {
  if (!snapshot) return 0;
  const ids = new Set(snapshot.roots.map(idOfRoot));
  for (const answer of snapshot.answers ?? []) ids.add(answer.rootID);
  return ids.size;
}
