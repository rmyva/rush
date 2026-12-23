import { ws } from "../../../backend/ws/client";
import { messagesCarburetor } from "../../../state/transcript/messages";

/**
 * Replaces a thinking part of a message.
 *
 * @param messageID - message id
 * @param thinking - the new thinking text
 * @param partIndex - which thinking part; omitted means the first
 */
export function updateMessageThinking(messageID: string, thinking: string, partIndex?: number): void {
  const sessionID = messagesCarburetor.sessionIDOf(messageID);
  if (!sessionID) return;
  ws.send("update_message_thinking", { sessionID, messageID, thinking, partIndex });
}
