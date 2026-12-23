import { ws } from "../../../backend/ws/client";
import { messagesCarburetor } from "../../../state/transcript/messages";

/**
 * Deletes one part of a message.
 *
 * @param messageID - message id
 * @param partIndex - part index
 */
export function deleteMessagePart(messageID: string, partIndex: number): void {
  const sessionID = messagesCarburetor.sessionIDOf(messageID);
  if (!sessionID) return;
  ws.send("delete_message_part", { sessionID, messageID, partIndex });
}
