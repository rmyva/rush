import { ws } from "../../../backend/ws/client";
import { messagesCarburetor } from "../../../state/transcript/messages";
import { logClientEvent } from "../../../backend/telemetry/logClientEvent";

/**
 * Re-runs the turn that starts at a message.
 *
 * @param messageID - message id
 */
export function rerunFromMessage(messageID: string): void {
  const sessionID = messagesCarburetor.sessionIDOf(messageID);
  if (!sessionID) return;
  logClientEvent("rerun_message", { sessionID, messageID });
  ws.send("rerun_message", { sessionID, messageID });
}
