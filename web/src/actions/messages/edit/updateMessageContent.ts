import { ws } from "../../../backend/ws/client";
import { messagesCarburetor } from "../../../state/transcript/messages";

/**
 * Replaces a message text.
 *
 * @param messageID - message id
 * @param content - the new text
 */
export function updateMessageContent(messageID: string, content: string): void {
  const sessionID = messagesCarburetor.sessionIDOf(messageID);
  if (!sessionID) return;
  ws.send("update_message_content", { sessionID, messageID, content });
}
