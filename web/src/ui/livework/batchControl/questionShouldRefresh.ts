/**
 * Whether a batch_answer verdict asks for a status refresh and draft
 * discard (the rebind renders the new question).
 *
 * @param result - the batch_control_result result string
 */
export function shouldRefreshOnResult(result: string): boolean {
  return result === "stale" || result === "unknown";
}
