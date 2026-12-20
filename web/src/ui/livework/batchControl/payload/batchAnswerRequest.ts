import { wsRequest } from "../../../../backend";
import type { BatchCommandReply } from "./batchControlTypes";

/**
 * Sends one batch_answer frame; the payload already echoes the displayed
 * snapshot's ref and revision. The reply is never "delivered".
 *
 * @param payload - the exact questionAnswerPayload
 */
export async function sendBatchAnswer(payload: unknown): Promise<BatchCommandReply> {
  return wsRequest("batch_answer", payload) as Promise<BatchCommandReply>;
}
