package broker

import (
	"database/sql"
	"errors"

	"mandarin/internal/protocol"
)

// Only new create requests opt in. Never wake creators of historical chats.
// A watch and its queued notice are cancelled together on revocation.
const completionSchema = `
 CREATE TABLE IF NOT EXISTS completions(
 child TEXT PRIMARY KEY REFERENCES creations(child), title TEXT NOT NULL,
 ready INTEGER NOT NULL, notice TEXT);
 CREATE INDEX IF NOT EXISTS watching ON completions(ready) WHERE notice IS NULL;
 CREATE TRIGGER IF NOT EXISTS revoke_completion AFTER INSERT ON history_blocks
 WHEN EXISTS(SELECT 1 FROM creations WHERE child=NEW.owner AND sender=NEW.reader)
 BEGIN
   UPDATE messages SET state='expired' WHERE state IN ('queued','leased')
     AND id=(SELECT notice FROM completions WHERE child=NEW.owner);
   DELETE FROM completions WHERE child=NEW.owner;
 END;`

// The child's worker checks locally, even if the chat itself is sandboxed.
// Recheck access and both addresses when committing the notice.
const watchSource = ` FROM completions w JOIN creations c ON c.child=w.child
 JOIN directory src ON src.id=c.child AND src.archived=0
 JOIN directory dst ON dst.id=c.sender AND dst.archived=0
 WHERE w.notice IS NULL AND src.agent=? AND src.node=? AND src.project=?
 AND NOT EXISTS(SELECT 1 FROM history_blocks WHERE owner=c.child AND reader=c.sender)`

func nextWatch(tx *sql.Tx, who actor, project string, now int64) (string, error) {
	var id string
	err := tx.QueryRow(`SELECT w.child`+watchSource+` AND w.ready<=? ORDER BY w.ready LIMIT 1`,
		who.agent, who.node, project, now).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if _, err = tx.Exec(`UPDATE completions SET ready=? WHERE child=?`, now+12, id); err != nil {
		return "", err
	}
	return id, nil
}

func notifyCreator(tx *sql.Tx, who actor, q protocol.Request, now int64) error {
	var creator, title string
	err := tx.QueryRow("SELECT c.sender,w.title"+watchSource+" AND w.child=?", who.agent, who.node, q.Project, q.Target).Scan(&creator, &title)
	if errors.Is(err, sql.ErrNoRows) {
		return nil // Already notified, archived or revoked during the check.
	}
	if err != nil {
		return err
	}
	var text string
	switch q.Text {
	case "ready":
		var alreadySent bool
		if err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM messages
 WHERE sender=? AND dest=? AND id NOT IN (SELECT message_id FROM room_deliveries))`, q.Target, creator).Scan(&alreadySent); err != nil {
			return err
		}
		if alreadySent {
			_, err = tx.Exec("DELETE FROM completions WHERE child=?", q.Target)
			return err
		}
		text = "Ответ готов в чате «" + title + "»."
	case "failed", "interrupted":
		text = "Ход в чате «" + title + "» завершился без результата (" + q.Text + ")."
	default:
		return errors.New("invalid completion state")
	}
	q = protocol.Request{Action: "send", Chat: q.Target, Target: creator, Text: text}
	r, err := queueDirect(tx, who, q, now)
	if err != nil {
		return err
	}
	_, err = tx.Exec("UPDATE completions SET notice=? WHERE child=?", r.Message.ID, q.Chat)
	return err
}
