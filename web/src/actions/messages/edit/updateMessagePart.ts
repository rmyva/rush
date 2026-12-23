import { ws } from "../../../backend/ws/client";
import { messagesCarburetor } from "../../../state/transcript/messages";

/**
 * Replaces the content of one part of a message.
 *
 * @param messageID - message id
 * @param partIndex - part index
 * @param content - the new content
 */
export function updateMessagePart(messageID: string, partIndex: number, content: string): void {
  const sessionID = messagesCarburetor.sessionIDOf(messageID);
  if (!sessionID) return;
  ws.send("update_message_part", { sessionID, messageID, partIndex, content });
}
