import { ws } from "../../../backend/ws/client";
import { messagesCarburetor } from "../../../state/transcript/messages";

/**
 * Pins or unpins a message.
 *
 * @param messageID - message id
 * @param pinned - the new pin state
 */
export function togglePinMessage(messageID: string, pinned: boolean): void {
  const sessionID = messagesCarburetor.sessionIDOf(messageID);
  if (!sessionID) return;
  ws.send("toggle_pin_message", { sessionID, messageID, pinned });
}
