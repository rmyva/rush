import type { BatchAnswerStatus } from "../../../domain/types";

/**
 * The label of an accepted answer. "Resumed" comes only from the server's
 * consumption receipt.
 *
 * @param answer - the delivery status the server reports
 */
export function deliveryLabel(answer: BatchAnswerStatus): string {
  if (answer.delivered) return "Resumed";
  if (answer.detail) return "Saved, cannot be delivered";
  switch (answer.state) {
    case "accepted":
      return "Saved, waiting to be delivered";
    case "stopped":
      return "Saved, cannot be delivered: the step was stopped";
    case "expired":
      return "Saved, cannot be delivered: the question expired";
    case "stale":
      return "Saved, cannot be delivered";
    default:
      return "Saved, delivery unknown";
  }
}
