package broker

import (
	"database/sql"
	"errors"
	"strings"

	"mandarin/internal/protocol"
)

// Until notice is set, position and fingerprint describe the finish cursor.
// notifyGrant atomically replaces them with the pinned answer's index and
// digest. Only rows with a notice can be read as results.
const grantResultSchema = `
 CREATE TABLE IF NOT EXISTS grant_results(
 grant_id TEXT PRIMARY KEY REFERENCES grants(id) ON DELETE CASCADE,
 position INTEGER NOT NULL, closed INTEGER NOT NULL, ready INTEGER NOT NULL,
 notice TEXT UNIQUE, fingerprint TEXT);
 CREATE TRIGGER IF NOT EXISTS revoke_grant_result AFTER INSERT ON history_blocks
 BEGIN
   UPDATE messages SET state='expired' WHERE state IN ('queued','leased')
     AND sender=NEW.owner AND dest=NEW.reader AND id IN (SELECT notice FROM grant_results);
   DELETE FROM grant_results WHERE grant_id IN
     (SELECT id FROM messages WHERE sender=NEW.reader AND dest=NEW.owner);
 END;`

const grantSource = ` FROM grant_results w JOIN messages m ON m.id=w.grant_id
 JOIN directory src ON src.id=m.dest AND src.archived=0
 JOIN directory dst ON dst.id=m.sender AND dst.archived=0
 WHERE w.notice IS NULL AND src.agent=? AND src.project=?
 AND NOT EXISTS(SELECT 1 FROM history_blocks WHERE owner=m.dest AND reader=m.sender)`

func nextGrantWatch(tx *sql.Tx, agent, project string, now int64, r *protocol.Response) error {
	err := tx.QueryRow(`SELECT w.grant_id,m.dest,w.position,coalesce(w.fingerprint,'')`+grantSource+`
 AND w.ready<=? AND w.closed>? ORDER BY w.ready,w.rowid LIMIT 1`, agent, project, now, now-86400).Scan(&r.WatchGrant, &r.Watch, &r.Offset, &r.WatchBoundary)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = tx.Exec("UPDATE grant_results SET ready=? WHERE grant_id=?", now+12, r.WatchGrant)
	return err
}

func notifyGrant(tx *sql.Tx, agent string, q protocol.Request, now int64) error {
	var title string
	var position int
	err := tx.QueryRow(`SELECT w.position,coalesce((SELECT title FROM titles WHERE id=m.dest),'')`+grantSource+` AND w.grant_id=? AND m.dest=?`, agent, q.Project, q.Key, q.Target).Scan(&position, &title)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	text := "Поручение завершено. Результат готов."
	if title = protocol.CleanTitle(title); title != "" {
		text = "Результат поручения готов в чате «" + title + "»."
	}
	switch q.Text {
	case "ready":
		if q.Offset < position {
			return errors.New("answer precedes finish")
		}
		position = q.Offset
		if len(q.Fingerprint) != 64 {
			return errors.New("missing result fingerprint")
		}
	case "failed", "interrupted":
		text = "Ход по поручению завершился без подтверждённого результата (" + q.Text + ")."
		q.Fingerprint = ""
	default:
		return errors.New("invalid completion state")
	}
	r, err := route(tx, agent, protocol.Request{Action: "reply", Chat: q.Target, Target: q.Key, Text: text}, now)
	if err != nil {
		return err
	}
	_, err = tx.Exec("UPDATE grant_results SET position=?, notice=?, fingerprint=? WHERE grant_id=?", position, r.Message.ID, q.Fingerprint, q.Key)
	return err
}

func grantResult(db *sql.DB, q *protocol.Request) (string, error) {
	if q.Action != "result" || !strings.HasPrefix(q.Target, "msg-") {
		return "", nil
	}
	var digest string
	err := db.QueryRow(`SELECT m.dest,w.position,w.fingerprint FROM grant_results w JOIN messages m ON m.id=w.grant_id
 WHERE w.grant_id=? AND m.sender=? AND w.notice IS NOT NULL AND w.fingerprint<>''`, q.Target, q.Chat).Scan(&q.Target, &q.Offset, &digest)
	if err != nil {
		return "", errors.New("no completed result for this grant and sender")
	}
	return digest, nil
}
