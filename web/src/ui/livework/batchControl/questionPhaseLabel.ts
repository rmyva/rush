// The operator-facing label of one resume phase constant
// (internal/session/batch/resume: PhaseWaiting, PhaseAnswered, ...).
/**
 * The label of one phase string.
 *
 * @param phase - the wire phase string
 */
export function phaseLabel(phase: string): string {
  switch (phase) {
    case "waiting_for_answer":
      return "Waiting";
    case "answered":
      return "Saved, not delivered";
    case "consumed":
      return "Resumed";
    case "expired":
      return "Expired";
    case "cancelled":
      return "Cancelled";
    default:
      return "";
  }
}
