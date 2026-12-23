import { ws } from "../../../backend/ws/client";
import { messagesCarburetor } from "../../../state/transcript/messages";

/**
 * Deletes one message.
 *
 * @param messageID - message id
 */
export function deleteMessage(messageID: string): void {
  const sessionID = messagesCarburetor.sessionIDOf(messageID);
  if (!sessionID) return;
  ws.send("delete_message", { sessionID, messageID });
}
