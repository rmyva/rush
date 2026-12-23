import { ws } from "../../../backend/ws/client";
import { messagesCarburetor } from "../../../state/transcript/messages";

/**
 * Deletes several messages, one request per owning session.
 *
 * @param messageIDs - message ids
 */
export function deleteMessages(messageIDs: readonly string[]): void {
  const bySession = new Map<string, string[]>();
  for (const id of messageIDs) {
    const sessionID = messagesCarburetor.sessionIDOf(id);
    if (!sessionID) continue;
    const ids = bySession.get(sessionID);
    if (ids) ids.push(id);
    else bySession.set(sessionID, [id]);
  }
  for (const [sessionID, ids] of bySession) ws.send("delete_messages", { sessionID, messageIDs: ids });
}
