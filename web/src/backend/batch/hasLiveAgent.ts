import type { TReadonly } from "@react-carburetor/core";
import type { BatchWorkNode, BatchWorkRoot, BatchWorkSnapshot } from "../../domain/types";

/** The node states of a step that still runs. */
const LIVE_STATES = new Set(["pending", "starting", "running", "cancelling"]);

/**
 * Whether the node is a live sub-agent step.
 *
 * @param node - the node
 */
const isLiveAgent = (node: TReadonly<BatchWorkNode>): boolean =>
  node.taskKind === "agent" && LIVE_STATES.has(node.state);

/**
 * Whether the root holds a live sub-agent step.
 *
 * @param root - the root
 */
const holdsLiveAgent = (root: TReadonly<BatchWorkRoot>): boolean => root.nodes.some(isLiveAgent);

/**
 * Whether a sub-agent step is live. It may ask at any moment, and no push
 * reports that its step parked, so the view re-reads while this holds.
 *
 * @param snapshot - the last applied snapshot
 */
export function hasLiveAgent(snapshot: TReadonly<BatchWorkSnapshot> | null | undefined): boolean {
  return !!snapshot && snapshot.roots.some(holdsLiveAgent);
}
