/**
 * The message for a batch_answer verdict that did not save the answer; empty
 * for an accepted one.
 *
 * @param result - the batch_control_result result string
 */
export function refusalMessage(result: string): string {
  switch (result) {
    case "":
    case "saved":
    case "replayed":
      return "";
    case "stale":
      return "Refused as stale: the question changed, this answer was not saved.";
    case "conflict":
      return "Refused: the question is already answered or closed, this answer was not saved.";
    case "unknown":
      return "Not confirmed: check the question's status before answering again.";
    default:
      return `Refused: ${result}, this answer was not saved.`;
  }
}
