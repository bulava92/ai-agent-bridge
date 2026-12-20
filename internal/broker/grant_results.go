package broker

import (
	"database/sql"
	"errors"
	"fmt"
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
 notice TEXT, fingerprint TEXT);
 CREATE INDEX IF NOT EXISTS grant_notice ON grant_results(notice) WHERE notice IS NOT NULL;
 CREATE TRIGGER IF NOT EXISTS revoke_grant_result AFTER INSERT ON history_blocks
 BEGIN
   UPDATE messages SET state='expired' WHERE state IN ('queued','leased')
     AND sender=NEW.owner AND dest=NEW.reader AND id IN (SELECT notice FROM grant_results);
   DELETE FROM grant_results WHERE grant_id IN
     (SELECT id FROM messages WHERE sender=NEW.reader AND dest=NEW.owner);
 END;`

// SQLite cannot drop the original inline UNIQUE constraint. Rebuild only
// that version, preserving both pending cursors and previously pinned answers.
func migrateGrantNotices(db *sql.DB) error {
	var legacy bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pragma_index_list('grant_results') WHERE origin='u')`).Scan(&legacy); err != nil || !legacy {
		return err
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.Exec(`DROP TRIGGER revoke_grant_result;
 DROP INDEX grant_notice;
 ALTER TABLE grant_results RENAME TO old_grant_results;` + grantResultSchema + `
 INSERT INTO grant_results(grant_id,position,closed,ready,notice,fingerprint)
 SELECT grant_id,position,closed,ready,notice,fingerprint FROM old_grant_results ORDER BY rowid;
 DROP TABLE old_grant_results;`)
	if err != nil {
		return err
	}
	return tx.Commit()
}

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
	var title, reader, boundary string
	var position int
	err := tx.QueryRow(`SELECT w.position,m.sender,coalesce(w.fingerprint,''),coalesce((SELECT title FROM titles WHERE id=m.dest),'')`+grantSource+` AND w.grant_id=? AND m.dest=? AND w.closed>?`, agent, q.Project, q.Key, q.Target, now-86400).Scan(&position, &reader, &boundary, &title)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	first := position
	text := "Поручение завершено. Результат готов."
	if title = protocol.CleanTitle(title); title != "" {
		text = "Результат поручения готов в чате «" + title + "»."
	}
	switch q.Text {
	case "ready":
		if q.Offset < position {
			return errors.New("answer precedes finish")
		}
		if q.ReportStart != nil {
			if *q.ReportStart < 0 || *q.ReportStart > position {
				return errors.New("invalid report boundary")
			}
			first = *q.ReportStart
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
	r, err := route(tx, agent, protocol.Request{Action: "reply", GrantNotice: true, Chat: q.Target, Target: q.Key, Text: text}, now)
	if err != nil {
		return err
	}
	// Only a confirmed final answer can cover several grants. Never cross a
	// reader, a visible user input or an invisible Antigravity message.
	res, err := tx.Exec(`UPDATE grant_results SET position=?, notice=?, fingerprint=?
 WHERE grant_id=? OR (?='ready' AND notice IS NULL AND closed>? AND position BETWEEN ? AND ?
 AND coalesce(fingerprint,'')=? AND grant_id IN (SELECT id FROM messages WHERE sender=? AND dest=?))`,
		position, r.Message.ID, q.Fingerprint, q.Key, q.Text, now-86400, first, position, boundary, reader, q.Target)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil || n < 2 {
		return err
	}
	text = fmt.Sprintf("Готов общий отчёт по %d поручениям", n)
	if n%10 == 1 && n%100 != 11 {
		text = fmt.Sprintf("Готов общий отчёт по %d поручению", n)
	}
	if title != "" {
		text += " в чате «" + title + "»"
	}
	_, err = tx.Exec("UPDATE messages SET body=? WHERE id=?", text+".", r.Message.ID)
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
