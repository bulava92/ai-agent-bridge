package broker

import (
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	_ "modernc.org/sqlite"

	"mandarin/internal/protocol"
)

func openDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`PRAGMA journal_mode=WAL;
 PRAGMA synchronous=FULL;
 PRAGMA foreign_keys=ON;
 CREATE TABLE IF NOT EXISTS chats(
 id TEXT PRIMARY KEY, agent TEXT NOT NULL, project TEXT NOT NULL, name TEXT NOT NULL, seen INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS history_blocks(owner TEXT,reader TEXT,PRIMARY KEY(owner,reader));
 CREATE TABLE IF NOT EXISTS creations(id INTEGER PRIMARY KEY,sender TEXT,created INTEGER,child TEXT UNIQUE);
 CREATE TABLE IF NOT EXISTS titles(id TEXT PRIMARY KEY,title TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS visibility(id TEXT PRIMARY KEY, archived INTEGER NOT NULL DEFAULT 0, misses INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS subagents(id TEXT PRIMARY KEY);
 DROP VIEW IF EXISTS directory;
 CREATE VIEW directory AS SELECT c.*,coalesce(v.archived,0) AS archived
 FROM chats c LEFT JOIN visibility v ON v.id=c.id WHERE coalesce(v.misses,0)<2 AND c.id NOT IN (SELECT id FROM subagents);
 CREATE TABLE IF NOT EXISTS messages(
 id TEXT PRIMARY KEY, sender TEXT NOT NULL, dest TEXT NOT NULL, body TEXT NOT NULL,
 parent TEXT NOT NULL, hops INTEGER NOT NULL, created INTEGER NOT NULL,
 state TEXT NOT NULL DEFAULT 'queued', ready INTEGER NOT NULL, tries INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS delivery_labels(id TEXT PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE, label TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS pending ON messages(state,ready);
 CREATE INDEX IF NOT EXISTS recent ON messages(created);` + grantSchema + completionSchema + grantResultSchema + roomSchema + modelSchema + batchSchema)
	if err == nil {
		err = migrateGrantNotices(db)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// A single broker owns the database. Each request, including a lease, is atomic.
func handle(db *sql.DB, agent string, q protocol.Request, now int64) (r protocol.Response, err error) {
	tx, err := db.Begin()
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	r, err = route(tx, agent, q, now)
	if err != nil {
		return r, err
	}
	return r, tx.Commit()
}

func route(tx *sql.Tx, agent string, q protocol.Request, now int64) (r protocol.Response, err error) {
	switch q.Action {
	case "health":
		return r, nil
	case "titles":
		// nil means confirmed absent. An omitted ID means unknown, e.g. an offline client.
		for id, info := range q.Titles {
			if info != nil && info.Subagent {
				_, err = tx.Exec(`INSERT OR IGNORE INTO subagents SELECT id FROM chats WHERE id=? AND agent=? AND project=?`, id, agent, q.Project)
				if err != nil {
					return r, err
				}
				continue
			}
			_, err = tx.Exec(`INSERT INTO visibility(id,misses) SELECT id,? FROM chats WHERE id=? AND agent=? AND project=?
 ON CONFLICT(id) DO UPDATE SET misses=CASE WHEN excluded.misses=0 THEN 0 ELSE min(2,misses+1) END
 WHERE (excluded.misses=0 AND misses>0) OR (excluded.misses=1 AND misses<2)`, info == nil, id, agent, q.Project)
			if err != nil {
				return r, err
			}
			if info == nil {
				continue
			}
			if info.UpdatedAt > 0 {
				_, err = tx.Exec(`UPDATE chats SET seen=? WHERE id=? AND agent=? AND project=? AND seen<>?`, info.UpdatedAt, id, agent, q.Project, info.UpdatedAt)
				if err != nil {
					return r, err
				}
			}
			if utf8.RuneCountInString(info.Title) > 240 {
				continue
			}
			_, err = tx.Exec(`INSERT INTO titles SELECT id,? FROM chats WHERE id=? AND agent=? AND project=?
 ON CONFLICT(id) DO UPDATE SET title=excluded.title WHERE title<>excluded.title`, info.Title, id, agent, q.Project)
			if err != nil {
				return r, err
			}
		}
		return r, nil
	case "list":
		rows, e := tx.Query(`SELECT c.id,c.agent,c.name,coalesce(t.title,''),NOT EXISTS(SELECT 1 FROM history_blocks WHERE owner=c.id AND reader=?) FROM directory c LEFT JOIN titles t ON t.id=c.id WHERE c.archived=?
 ORDER BY (trim(coalesce(t.title,''))<>'') DESC,c.seen DESC,c.id`, q.Chat, q.Archived)
		if e != nil {
			return r, e
		}
		defer rows.Close()
		for rows.Next() {
			var c protocol.Chat
			if e = rows.Scan(&c.ID, &c.Agent, &c.Name, &c.Title, &c.Shared); e != nil {
				return r, e
			}
			r.Chats = append(r.Chats, c)
		}
		return r, rows.Err()
	case "take":
		// Retry only after the previous worker's lease expires. Never cross AGY projects.
		m := &r.Message
		var senderAgent, title string
		err = tx.QueryRow(`SELECT m.id,sender,m.dest,coalesce(rm.body,m.body),parent,s.agent,coalesce(l.label,''),coalesce(t.title,''),coalesce(rs.title,''),coalesce(cm.model,'')
 FROM messages m LEFT JOIN room_mail rm ON rm.message_id=m.id LEFT JOIN chat_models cm ON cm.chat_id=m.dest LEFT JOIN review_starts rs ON rs.grant_id=m.id LEFT JOIN delivery_labels l ON l.id=m.id JOIN directory c ON c.id=m.dest AND c.archived=0
 JOIN chats s ON s.id=m.sender LEFT JOIN titles t ON t.id=s.id
   WHERE (rm.message_id IS NULL OR (rm.closed=0 AND rm.seen IS NOT NULL)) AND c.agent=? AND c.project=? AND NOT EXISTS(SELECT 1 FROM grants g WHERE g.id=m.id AND (g.state<>'pending' OR g.expires<=?)) AND m.state IN ('queued','leased') AND ready<=? AND created>?
   ORDER BY created,m.rowid LIMIT 1`, agent, q.Project, now, now, now-86400).Scan(
			&m.ID, &m.From, &m.To, &m.Text, &m.Reply, &senderAgent, &m.Label, &title, &m.StartTitle, &m.Model)
		if errors.Is(err, sql.ErrNoRows) {
			r.Watch, err = nextWatch(tx, agent, q.Project, now)
			if err == nil && r.Watch == "" {
				err = nextGrantWatch(tx, agent, q.Project, now, &r)
			}
			return r, err
		}
		if err != nil {
			return r, err
		}
		// Keep the original signature on retries and in the recipient's inbox.
		if m.Label == "" {
			m.Label = protocol.MessageLabel(senderAgent, title)
			if _, err = tx.Exec("INSERT INTO delivery_labels VALUES(?,?)", m.ID, m.Label); err != nil {
				return r, err
			}
		}
		_, err = tx.Exec("UPDATE messages SET state='leased',ready=?,tries=tries+1 WHERE id=?", now+90, m.ID)
		return r, err
	case "finished":
		if q.Key != "" {
			return r, notifyGrant(tx, agent, q, now)
		}
		return r, notifyCreator(tx, agent, q, now)
	case "ack", "fail":
		state := "delivered"
		if q.Action == "fail" {
			state = "queued"
		}
		res, e := tx.Exec(`UPDATE messages SET state=?,ready=?+min(300,10*tries)
   WHERE id=? AND state='leased' AND dest IN (SELECT id FROM chats WHERE agent=?)`, state, now, q.Target, agent)
		if e != nil {
			return r, e
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return r, errors.New("no matching delivery lease")
		}
		return r, nil
	}
	if !protocol.UUID.MatchString(q.Chat) {
		return r, errors.New("run inside a Codex or Antigravity conversation")
	}
	if q.Action == "register" {
		if utf8.RuneCountInString(q.Text) > 120 || strings.ContainsAny(q.Text, "\n\r\x1b") {
			return r, errors.New("invalid chat name")
		}
		res, e := tx.Exec(`INSERT INTO chats VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
   name=CASE WHEN excluded.name='' THEN chats.name ELSE excluded.name END, project=excluded.project
   WHERE chats.agent=excluded.agent`, q.Chat, agent, q.Project, q.Text, now)
		if e != nil {
			return r, e
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return r, errors.New("chat belongs to another agent")
		}
		return r, nil
	}
	var project string
	if e := tx.QueryRow("SELECT project FROM chats WHERE id=? AND agent=?", q.Chat, agent).Scan(&project); e != nil {
		return r, errors.New("register this chat first")
	}
	switch q.Action {
	case "room-create", "room-list", "room-send", "room-history", "room-leave", "room-close":
		return roomAction(tx, agent, q, now)
	case "batch":
		if q.Parent != "" {
			// The original sender can inspect only the batch of its own grant.
			var owner, key string
			if err := tx.QueryRow(`SELECT b.owner,b.request_key FROM batches b JOIN messages m ON m.id=b.parent
 WHERE b.parent=? AND m.sender=? AND b.owner=m.dest`, q.Parent, q.Chat).Scan(&owner, &key); err != nil {
				return r, errors.New("no batch for this parent and sender")
			}
			return batchStatus(tx, owner, key)
		}
		return batchStatus(tx, q.Chat, q.Key)
	case "grants":
		return listGrants(tx, q.Chat, now)
	case "grant", "claim", "cancel", "check", "finish":
		if q.Action == "cancel" && strings.HasPrefix(q.Target, "batch-") {
			var key string
			if tx.QueryRow("SELECT request_key FROM batches WHERE id=? AND owner=?", q.Target, q.Chat).Scan(&key) != nil {
				return r, errors.New("no batch for this chat")
			}
			if e := cancelBatch(tx, q.Target); e != nil {
				return r, e
			}
			return batchStatus(tx, q.Chat, key)
		}
		return grantAction(tx, q, now)
	case "archive", "restore":
		res, e := tx.Exec(`INSERT INTO visibility(id,archived)
 SELECT id,? FROM directory WHERE id=? AND (agent=? OR EXISTS(
 SELECT 1 FROM creations WHERE child=directory.id AND sender=?))
 ON CONFLICT(id) DO UPDATE SET archived=excluded.archived`, q.Action == "archive", q.Target, agent, q.Chat)
		if e != nil {
			return r, e
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return r, errors.New("select an existing chat on your platform or one you created")
		}
		return r, nil
	case "origin":
		err = tx.QueryRow("SELECT sender,child FROM creations WHERE child=?", q.Chat).Scan(&r.Message.From, &r.Message.To)
		if errors.Is(err, sql.ErrNoRows) {
			return r, errors.New("this chat was not created through Mandarin")
		}
		return r, err
	case "inbox":
		// Count indistinguishable deliveries before limiting the displayed page.
		rows, e := tx.Query(`SELECT m.id,sender,m.dest,coalesce(rm.body,m.body),parent,m.state,coalesce(l.label,''),
 coalesce(rm.room_id,''),coalesce(rm.post_id,''),coalesce(rm.seq,0),rm.seen,coalesce(rm.parent_id,''),
 CASE WHEN rm.post_id IS NOT NULL THEN 'room' WHEN g.id IS NOT NULL THEN 'grant' WHEN w.notice IS NOT NULL THEN 'completion' ELSE 'message' END,
 (SELECT json_group_array(grant_id ORDER BY rowid) FROM grant_results WHERE notice=m.id),
 count(*) FILTER(WHERE m.state IN ('delivered','leased')) OVER (PARTITION BY l.label,coalesce(rm.body,m.body))>1
 FROM messages m LEFT JOIN room_mail rm ON rm.message_id=m.id LEFT JOIN delivery_labels l ON l.id=m.id
 LEFT JOIN grants g ON g.id=m.id LEFT JOIN completions w ON w.notice=m.id
 WHERE m.dest=? AND (rm.message_id IS NULL OR (rm.seen IS NOT NULL AND m.state IN ('leased','delivered'))) ORDER BY m.rowid DESC LIMIT 30`, q.Chat)
		if e != nil {
			return r, e
		}
		defer rows.Close()
		for rows.Next() {
			var m protocol.Message
			var ids []byte
			if e = rows.Scan(&m.ID, &m.From, &m.To, &m.Text, &m.Reply, &m.Status, &m.Label, &m.RoomID, &m.PostID, &m.Seq, &m.After, &m.Parent, &m.Kind, &ids, &m.Ambiguous); e != nil {
				return r, e
			}
			if e = json.Unmarshal(ids, &m.GrantIDs); e != nil {
				return r, e
			}
			if len(m.GrantIDs) > 0 {
				m.Kind = "grant-completion"
			}
			r.Inbox = append(r.Inbox, m)
		}
		return r, rows.Err()
	case "status":
		err = tx.QueryRow(`SELECT id,sender,dest,state FROM messages WHERE id=? AND (sender=? OR dest=?)`, q.Target, q.Chat, q.Chat).Scan(&r.Message.ID, &r.Message.From, &r.Message.To, &r.Message.Status)
		return r, err
	case "send", "reply", "delegate":
		m := protocol.Message{From: q.Chat, To: q.Target, Text: strings.TrimSpace(q.Text), Status: "queued"}
		if m.Text == "" || utf8.RuneCountInString(m.Text) > 4000 || strings.ContainsAny(m.Text, "\x00\x1b") {
			return r, errors.New("expected a message of 1–4000 characters")
		}
		hops := 1
		if q.Action == "reply" {
			m.Reply = q.Target
			if e := tx.QueryRow("SELECT sender,hops+1 FROM messages WHERE id=? AND dest=? AND id NOT IN (SELECT message_id FROM room_deliveries) AND state IN ('leased','delivered')", q.Target, q.Chat).Scan(&m.To, &hops); e != nil {
				return r, errors.New("unknown incoming message")
			}
		}
		var peer string
		if e := tx.QueryRow("SELECT agent FROM directory WHERE id=? AND archived=0", m.To).Scan(&peer); e != nil {
			return r, errors.New("select an active chat on the other platform")
		}
		if peer == agent && q.Action != "delegate" && !q.GrantNotice {
			// Same-platform clarification is limited to the reply chain of
			// a live batch grant. The normal hop and delivery limits apply.
			var live bool
			if q.Action != "reply" || tx.QueryRow(`WITH RECURSIVE chain(id) AS (
 SELECT ? UNION SELECT m.parent FROM messages m JOIN chain ON m.id=chain.id WHERE m.parent<>'')
 SELECT EXISTS(SELECT 1 FROM chain JOIN batch_children c ON c.grant_id=chain.id
 JOIN grants g ON g.id=c.grant_id JOIN batches b ON b.id=c.batch
 WHERE (g.state='active' OR (g.state='pending' AND g.expires>?)) AND `+liveBatch+`)`, m.Reply, now).Scan(&live) != nil || !live {
				return r, errors.New("expected a reply to a live helper grant")
			}
		}
		// Suppress repeated sends even when a client retried after losing its response.
		if q.Action != "delegate" && !q.GrantNotice {
			err = tx.QueryRow(`SELECT id,state FROM messages WHERE id NOT IN (SELECT id FROM grants) AND id NOT IN (SELECT message_id FROM room_deliveries) AND sender=? AND dest=? AND body=? AND parent=? AND created>? LIMIT 1`, m.From, m.To, m.Text, m.Reply, now-30).Scan(&m.ID, &m.Status)
			if err == nil {
				r.Message = m
				return r, nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return r, err
			}
		}
		var minute, pair int
		err = tx.QueryRow(`SELECT count(*) FILTER(WHERE created>?),count(*) FILTER(WHERE (sender=? AND dest=?) OR (sender=? AND dest=?))
   FROM messages WHERE created>? AND id NOT IN (SELECT message_id FROM room_deliveries)`, now-60, m.From, m.To, m.To, m.From, now-600).Scan(&minute, &pair)
		if err != nil {
			return r, err
		}
		if minute >= 10 || pair >= 12 || hops > 12 {
			return r, errors.New("conversation limit reached")
		}
		m.ID = "msg-" + rand.Text()[:16]
		_, err = tx.Exec(`INSERT INTO messages(id,sender,dest,body,parent,hops,created,ready) VALUES(?,?,?,?,?,?,?,?)`, m.ID, m.From, m.To, m.Text, m.Reply, hops, now, now)
		r.Message = m
		return r, err
	}
	return r, errors.New("unknown command")
}

func expire(db *sql.DB, now time.Time) error {
	// An ambiguous create may have consumed a one-shot approval without a child ID.
	if _, err := db.Exec("DELETE FROM issued WHERE grant_id IS NULL AND NOT EXISTS (SELECT 1 FROM creations WHERE sender=issued.sender AND created>=?)", now.Unix()-devGrantWindow-5); err != nil {
		return err
	}
	if _, err := db.Exec("UPDATE grants SET approval='' WHERE expires<=? AND approval<>''", now.Unix()); err != nil {
		return err
	}
	if _, err := db.Exec("UPDATE messages SET state='expired' WHERE state IN ('queued','leased') AND (created<=? OR id IN (SELECT id FROM grants WHERE expires<=? OR state='cancelled'))", now.Unix()-86400, now.Unix()); err != nil {
		return err
	}
	_, err := db.Exec("DELETE FROM messages WHERE created<=? AND id NOT IN (SELECT id FROM grants WHERE state='active' UNION SELECT grant_id FROM grant_results WHERE closed>?)", now.Unix()-7*86400, now.Unix()-7*86400)
	if err != nil {
		return err
	}
	if _, err = db.Exec("DELETE FROM room_posts WHERE created<=?", now.Unix()-7*86400); err != nil {
		return err
	}
	_, err = db.Exec("DELETE FROM rooms WHERE closed=1 AND created<=? AND NOT EXISTS(SELECT 1 FROM room_posts WHERE room_id=rooms.id)", now.Unix()-600)
	return err
}
