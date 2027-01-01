package broker

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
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
 id TEXT PRIMARY KEY, agent TEXT NOT NULL, node TEXT NOT NULL DEFAULT '', project TEXT NOT NULL, name TEXT NOT NULL, seen INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS history_blocks(owner TEXT,reader TEXT,PRIMARY KEY(owner,reader));
 CREATE TABLE IF NOT EXISTS creations(id INTEGER PRIMARY KEY,sender TEXT,created INTEGER,child TEXT UNIQUE);
 CREATE TABLE IF NOT EXISTS titles(id TEXT PRIMARY KEY,title TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS visibility(id TEXT PRIMARY KEY, archived INTEGER NOT NULL DEFAULT 0, misses INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS subagents(id TEXT PRIMARY KEY);

 CREATE TABLE IF NOT EXISTS messages(
 id TEXT PRIMARY KEY, sender TEXT NOT NULL, dest TEXT NOT NULL, body TEXT NOT NULL,
 parent TEXT NOT NULL, hops INTEGER NOT NULL, created INTEGER NOT NULL,
 state TEXT NOT NULL DEFAULT 'queued', ready INTEGER NOT NULL, tries INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS delivery_labels(id TEXT PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE, label TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS pending ON messages(state,ready);
 CREATE INDEX IF NOT EXISTS recent ON messages(created);` + completionSchema + roomSchema + modelSchema + lockSchema)
	if err == nil {
		err = migrateNodeSchema(db, protocol.LocalNode())
	}
	if err == nil {
		_, err = db.Exec(`CREATE INDEX IF NOT EXISTS chats_owner ON chats(agent,node,project);
 DROP VIEW IF EXISTS directory;
 CREATE VIEW directory AS SELECT c.*,coalesce(v.archived,0) AS archived
 FROM chats c LEFT JOIN visibility v ON v.id=c.id WHERE coalesce(v.misses,0)<2 AND c.id NOT IN (SELECT id FROM subagents);`)
	}
	if err == nil {
		// On upgrade, keep prior service messages in history but never deliver
		// an unfinished request or its notice as a new direct message.
		var legacy bool
		err = db.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name='revoke_grant_result')").Scan(&legacy)
		if err == nil && legacy {
			_, err = db.Exec(`BEGIN;
 UPDATE messages SET state='expired' WHERE state IN ('queued','leased')
 AND id IN (SELECT id FROM grants UNION SELECT notice FROM grant_results);
 DROP TRIGGER revoke_grant_result;
 COMMIT;`)
		}
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func hasColumn(db *sql.DB, table, col string) (bool, error) {
	rows, err := db.Query("PRAGMA table_info(" + table + ")")
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var cid, notNull, pk int
		var name, typ string
		var dflt sql.NullString
		if err = rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			return false, err
		}
		if name == col {
			return true, nil
		}
	}
	return false, rows.Err()
}

func migrateNodeSchema(db *sql.DB, localNode string) error {
	for _, table := range []string{"chats", "file_locks"} {
		ok, err := hasColumn(db, table, "node")
		if err != nil {
			return err
		}
		if !ok {
			if _, err = db.Exec("ALTER TABLE " + table + " ADD COLUMN node TEXT NOT NULL DEFAULT ''"); err != nil {
				return err
			}
		}
		if _, err = db.Exec("UPDATE "+table+" SET node=? WHERE node=''", localNode); err != nil {
			return err
		}
	}
	return nil
}

// A single broker owns the database. Each request, including a lease, is atomic.
func handle(db *sql.DB, who actor, q protocol.Request, now int64) (r protocol.Response, err error) {
	tx, err := db.Begin()
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	r, err = route(tx, who, q, now)
	if err != nil {
		return r, err
	}
	return r, tx.Commit()
}

func route(tx *sql.Tx, who actor, q protocol.Request, now int64) (r protocol.Response, err error) {
	switch q.Action {
	case "health":
		return r, nil
	case "locks":
		return lockAction(tx, who, q, now)
	case "titles":
		// nil means confirmed absent. An omitted ID means unknown, e.g. an offline client.
		for id, info := range q.Titles {
			if info != nil && info.Subagent {
				_, err = tx.Exec(`INSERT OR IGNORE INTO subagents SELECT id FROM chats WHERE id=? AND agent=? AND node=? AND project=?`, id, who.agent, who.node, q.Project)
				if err != nil {
					return r, err
				}
				continue
			}
			_, err = tx.Exec(`INSERT INTO visibility(id,misses) SELECT id,? FROM chats WHERE id=? AND agent=? AND node=? AND project=?
 ON CONFLICT(id) DO UPDATE SET misses=CASE WHEN excluded.misses=0 THEN 0 ELSE min(2,misses+1) END
 WHERE (excluded.misses=0 AND misses>0) OR (excluded.misses=1 AND misses<2)`, info == nil, id, who.agent, who.node, q.Project)
			if err != nil {
				return r, err
			}
			if info == nil {
				continue
			}
			if info.Archived != nil {
				_, err = tx.Exec(`UPDATE visibility SET archived=? WHERE id=? AND archived<>?
 AND id IN (SELECT id FROM chats WHERE agent=? AND node=? AND project=?)`, *info.Archived, id, *info.Archived, who.agent, who.node, q.Project)
				if err != nil {
					return r, err
				}
			}
			if info.UpdatedAt > 0 {
				_, err = tx.Exec(`UPDATE chats SET seen=? WHERE id=? AND agent=? AND node=? AND project=? AND seen<>?`, info.UpdatedAt, id, who.agent, who.node, q.Project, info.UpdatedAt)
				if err != nil {
					return r, err
				}
			}
			if utf8.RuneCountInString(info.Title) > 240 {
				continue
			}
			_, err = tx.Exec(`INSERT INTO titles SELECT id,? FROM chats WHERE id=? AND agent=? AND node=? AND project=?
 ON CONFLICT(id) DO UPDATE SET title=excluded.title WHERE title<>excluded.title`, info.Title, id, who.agent, who.node, q.Project)
			if err != nil {
				return r, err
			}
		}
		return r, nil
	case "list":
		rows, e := tx.Query(`SELECT c.id,c.agent,c.node,c.name,coalesce(t.title,''),NOT EXISTS(SELECT 1 FROM history_blocks WHERE owner=c.id AND reader=?) FROM directory c LEFT JOIN titles t ON t.id=c.id WHERE c.archived=?
 ORDER BY (trim(coalesce(t.title,''))<>'') DESC,c.seen DESC,c.id`, q.Chat, q.Archived)
		if e != nil {
			return r, e
		}
		defer rows.Close()
		for rows.Next() {
			var c protocol.Chat
			if e = rows.Scan(&c.ID, &c.Agent, &c.Node, &c.Name, &c.Title, &c.Shared); e != nil {
				return r, e
			}
			r.Chats = append(r.Chats, c)
		}
		return r, rows.Err()
	case "take":
		// Retry only after the previous worker's lease expires. Never cross AGY projects.
		var hasDue bool
		if err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM messages WHERE state IN ('queued','leased') AND ready<=? AND created>?)`, now, now-86400).Scan(&hasDue); err != nil {
			return r, err
		}
		if !hasDue {
			r.Watch, err = nextWatch(tx, who, q.Project, now)
			return r, err
		}
		m := &r.Message
		var senderAgent, senderNode, title string
		err = tx.QueryRow(`SELECT m.id,sender,m.dest,coalesce(rm.body,m.body),parent,s.agent,s.node,coalesce(l.label,''),coalesce(t.title,''),coalesce(cm.model,'')
 FROM messages m LEFT JOIN room_mail rm ON rm.message_id=m.id LEFT JOIN chat_models cm ON cm.chat_id=m.dest LEFT JOIN delivery_labels l ON l.id=m.id JOIN directory c ON c.id=m.dest AND c.archived=0
 JOIN chats s ON s.id=m.sender LEFT JOIN titles t ON t.id=s.id
   WHERE (rm.message_id IS NULL OR (rm.closed=0 AND rm.seen IS NOT NULL)) AND c.agent=? AND c.node=? AND c.project=? AND m.state IN ('queued','leased') AND ready<=? AND created>?
   ORDER BY created,m.rowid LIMIT 1`, who.agent, who.node, q.Project, now, now-86400).Scan(
			&m.ID, &m.From, &m.To, &m.Text, &m.Reply, &senderAgent, &senderNode, &m.Label, &title, &m.Model)
		if errors.Is(err, sql.ErrNoRows) {
			r.Watch, err = nextWatch(tx, who, q.Project, now)
			return r, err
		}
		if err != nil {
			return r, err
		}
		// Keep the original signature on retries and in the recipient's inbox.
		if m.Label == "" {
			m.Label = protocol.MessageLabelForNode(senderAgent, senderNode, title)
			if _, err = tx.Exec("INSERT INTO delivery_labels VALUES(?,?)", m.ID, m.Label); err != nil {
				return r, err
			}
		}
		m.Node = senderNode
		_, err = tx.Exec("UPDATE messages SET state='leased',ready=?,tries=tries+1 WHERE id=?", now+90, m.ID)
		return r, err
	case "finished":
		return r, notifyCreator(tx, who, q, now)
	case "ack", "fail":
		state := "delivered"
		if q.Action == "fail" {
			state = "queued"
		}
		res, e := tx.Exec(`UPDATE messages SET state=?,ready=?+min(300,10*tries)
   WHERE id=? AND state='leased' AND dest IN (SELECT id FROM chats WHERE agent=? AND node=?)`, state, now, q.Target, who.agent, who.node)
		if e != nil {
			return r, e
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return r, errors.New("no matching delivery lease")
		}
		return r, nil
	}
	if !protocol.UUID.MatchString(q.Chat) {
		return r, errors.New("run inside a registered client conversation")
	}
	if q.Action == "register" {
		if utf8.RuneCountInString(q.Text) > 120 || strings.ContainsAny(q.Text, "\n\r\x1b") {
			return r, errors.New("invalid chat name")
		}
		res, e := tx.Exec(`INSERT INTO chats(id,agent,node,project,name,seen) VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
   name=CASE WHEN excluded.name='' THEN chats.name ELSE excluded.name END, project=excluded.project
   WHERE chats.agent=excluded.agent AND chats.node=excluded.node`, q.Chat, who.agent, who.node, q.Project, q.Text, now)
		if e != nil {
			return r, e
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return r, errors.New("chat belongs to another agent")
		}
		if _, e = tx.Exec(`UPDATE visibility SET misses=0 WHERE id=? AND misses>0`, q.Chat); e != nil {
			return r, e
		}
		return r, nil
	}
	var project string
	if e := tx.QueryRow("SELECT project FROM chats WHERE id=? AND agent=? AND node=?", q.Chat, who.agent, who.node).Scan(&project); e != nil {
		return r, errors.New("register this chat first")
	}
	switch q.Action {
	case "room-create", "room-list", "room-send", "room-history", "room-leave", "room-close":
		return roomAction(tx, who, q, now)
	case "lock", "unlock":
		return lockAction(tx, who, q, now)
	case "archive", "restore":
		res, e := tx.Exec(`INSERT INTO visibility(id,archived)
 SELECT id,? FROM directory WHERE id=?
 ON CONFLICT(id) DO UPDATE SET archived=excluded.archived`, q.Action == "archive", q.Target)
		if e != nil {
			return r, e
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return r, errors.New("unknown chat")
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
		rows, e := tx.Query(`SELECT m.id,sender,m.dest,coalesce(rm.body,m.body),parent,m.state,coalesce(l.label,''),s.node,
 coalesce(rm.room_id,''),coalesce(rm.post_id,''),coalesce(rm.seq,0),rm.seen,coalesce(rm.parent_id,''),
 CASE WHEN rm.post_id IS NOT NULL THEN 'room' WHEN w.notice IS NOT NULL THEN 'completion' ELSE 'message' END,
 count(*) FILTER(WHERE m.state IN ('delivered','leased')) OVER (PARTITION BY l.label,coalesce(rm.body,m.body))>1
 FROM messages m JOIN chats s ON s.id=m.sender LEFT JOIN room_mail rm ON rm.message_id=m.id LEFT JOIN delivery_labels l ON l.id=m.id
 LEFT JOIN completions w ON w.notice=m.id
 WHERE m.dest=? AND (rm.message_id IS NULL OR (rm.seen IS NOT NULL AND m.state IN ('leased','delivered'))) ORDER BY m.rowid DESC LIMIT 30`, q.Chat)
		if e != nil {
			return r, e
		}
		defer rows.Close()
		for rows.Next() {
			var m protocol.Message
			if e = rows.Scan(&m.ID, &m.From, &m.To, &m.Text, &m.Reply, &m.Status, &m.Label, &m.Node, &m.RoomID, &m.PostID, &m.Seq, &m.After, &m.Parent, &m.Kind, &m.Ambiguous); e != nil {
				return r, e
			}
			r.Inbox = append(r.Inbox, m)
		}
		return r, rows.Err()
	case "status":
		err = tx.QueryRow(`SELECT id,sender,dest,state FROM messages WHERE id=? AND (sender=? OR dest=?)`, q.Target, q.Chat, q.Chat).Scan(&r.Message.ID, &r.Message.From, &r.Message.To, &r.Message.Status)
		return r, err
	case "send", "reply":
		r, err = queueDirect(tx, who, q, now)
		if err == nil {
			_, err = tx.Exec(`DELETE FROM completions WHERE child=? AND notice IS NULL
 AND EXISTS(SELECT 1 FROM creations WHERE child=? AND sender=?)`, r.Message.From, r.Message.From, r.Message.To)
		}
		return r, err
	}
	return r, errors.New("unknown command")
}

func queueDirect(tx *sql.Tx, who actor, q protocol.Request, now int64) (r protocol.Response, err error) {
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
	var dstAgent, dstNode string
	err = tx.QueryRow("SELECT agent,node FROM directory WHERE id=? AND archived=0", m.To).Scan(&dstAgent, &dstNode)
	if errors.Is(err, sql.ErrNoRows) || m.To == m.From {
		return r, errors.New("select another active chat")
	}
	if err != nil {
		return r, err
	}
	if dstAgent == who.agent && dstNode == who.node {
		return r, errors.New("same-platform chat on the same node; use native messaging instead of Mandarin")
	}
	if isAckOnly(m.Text) {
		return r, errors.New("skip ack-only message; send only a result, plan, question, or blocker")
	}
	// Suppress repeated sends even when a client retried after losing its response.
	err = tx.QueryRow(`SELECT id,state FROM messages WHERE id NOT IN (SELECT message_id FROM room_deliveries) AND sender=? AND dest=? AND body=? AND parent=? AND created>? LIMIT 1`, m.From, m.To, m.Text, m.Reply, now-30).Scan(&m.ID, &m.Status)
	if err == nil {
		r.Message = m
		return r, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return r, err
	}
	if err = directLimit(tx, m.From, m.To, hops, now); err != nil {
		return r, err
	}
	m.ID = "msg-" + rand.Text()[:16]
	_, err = tx.Exec(`INSERT INTO messages(id,sender,dest,body,parent,hops,created,ready) VALUES(?,?,?,?,?,?,?,?)`, m.ID, m.From, m.To, m.Text, m.Reply, hops, now, now)
	r.Message = m
	return r, err
}

func directLimit(tx *sql.Tx, from, to string, hops int, now int64) error {
	limitHops := protocol.PositiveIntSetting("MANDARIN_LIMIT_HOPS", 40)
	if hops > limitHops {
		return errors.New("reply chain depth limit reached; use send to start a new thread")
	}
	limitMinute := protocol.PositiveIntSetting("MANDARIN_LIMIT_MINUTE", 20)
	var nextMinute int64
	if err := tx.QueryRow(`SELECT coalesce((SELECT created+60 FROM messages
		WHERE sender=? AND created>? AND id NOT IN (SELECT message_id FROM room_deliveries)
		ORDER BY created DESC LIMIT 1 OFFSET ?), 0)`,
		from, now-60, limitMinute-1).Scan(&nextMinute); err != nil {
		return err
	}
	if nextMinute > now {
		return fmt.Errorf("rate limit reached (minute); retry after %ds", nextMinute-now)
	}
	limitPair := protocol.PositiveIntSetting("MANDARIN_LIMIT_PAIR_10M", 30)
	var nextPair int64
	if err := tx.QueryRow(`SELECT coalesce((SELECT created+600 FROM messages
		WHERE ((sender=? AND dest=?) OR (sender=? AND dest=?)) AND created>? AND id NOT IN (SELECT message_id FROM room_deliveries)
		ORDER BY created DESC LIMIT 1 OFFSET ?), 0)`,
		from, to, to, from, now-600, limitPair-1).Scan(&nextPair); err != nil {
		return err
	}
	if nextPair > now {
		return fmt.Errorf("pair rate limit reached; retry after %ds", nextPair-now)
	}
	return nil
}

func isAckOnly(s string) bool {
	if utf8.RuneCountInString(s) > 80 {
		return false
	}
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || (r >= 'а' && r <= 'я') || r == 'ё' {
			b.WriteRune(r)
		} else {
			b.WriteByte(' ')
		}
	}
	words := strings.Fields(b.String())
	if len(words) == 0 {
		return true
	}
	for _, w := range words {
		switch w {
		case "ok", "okay", "ack", "got", "it", "roger", "noted", "thanks", "thx", "ty", "copy", "starting", "working",
			"ок", "окей", "оке", "принял", "приняла", "принято", "задачу", "задача", "взял", "взяла", "беру",
			"в", "работу", "работе", "работаю", "начинаю", "начал", "начала", "стартую", "понял", "поняла",
			"понятно", "ясно", "ладно", "хорошо", "спасибо", "спс", "ага", "пошёл", "пошел", "пошла", "делать", "иду", "сейчас":
		default:
			return false
		}
	}
	return true
}

func expire(db *sql.DB, now time.Time) error {
	if _, err := db.Exec("DELETE FROM file_locks WHERE expires<=?", now.Unix()); err != nil {
		return err
	}
	if _, err := db.Exec("UPDATE messages SET state='expired' WHERE state IN ('queued','leased') AND created<=?", now.Unix()-86400); err != nil {
		return err
	}
	_, err := db.Exec("DELETE FROM messages WHERE created<=?", now.Unix()-7*86400)
	if err != nil {
		return err
	}
	if _, err = db.Exec("DELETE FROM room_posts WHERE created<=?", now.Unix()-7*86400); err != nil {
		return err
	}
	if _, err = db.Exec(`DELETE FROM completions WHERE notice IS NULL AND child IN (
 SELECT c.child FROM creations c
 LEFT JOIN visibility vs ON vs.id=c.child
 LEFT JOIN visibility vd ON vd.id=c.sender
 WHERE coalesce(vs.misses,0)>=2 OR coalesce(vd.misses,0)>=2)`); err != nil {
		return err
	}
	_, err = db.Exec("DELETE FROM rooms WHERE closed=1 AND created<=? AND NOT EXISTS(SELECT 1 FROM room_posts WHERE room_id=rooms.id)", now.Unix()-600)
	return err
}
