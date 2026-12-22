import type { BatchWorkSnapshot } from "../../../domain/types";
import { batchWorkCarburetor } from "../../../state/runtime/batchWork";
import { requestBatchControl } from "./payload/requestBatchControl";

/** How often a view re-reads what no push reports. */
const BATCH_POLL_MS = 2000;

/**
 * One quiet status re-read of a session; a failed read is retried on the next tick.
 *
 * @param sessionID - the session
 */
const readBatchStatus = async (sessionID: string): Promise<void> => {
  try {
    const reply = await requestBatchControl("status", { sessionID });
    const next = reply.payload as BatchWorkSnapshot;
    if (reply.type === "session_batch_work" && next.sessionID === sessionID) batchWorkCarburetor.applySnapshot(next);
  } catch {
    // Offline or slow: the reconnect or the next tick reads again.
  }
};

/**
 * Re-reads a session's batch status until the returned function is called.
 *
 * @param sessionID - the session
 */
export function startBatchPoll(sessionID: string): () => void {
  const timer = window.setInterval(() => void readBatchStatus(sessionID), BATCH_POLL_MS);
  return () => window.clearInterval(timer);
}
