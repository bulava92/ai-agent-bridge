package broker

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"mandarin/internal/protocol"
)

type task struct {
	request protocol.Request
	agent   string
	project string
	answer  chan protocol.View
	taken   bool
}

// Read requests and results live only for the duration of the foreground CLI
// request. Never replay a creation after a timeout or broker restart.
type pending struct {
	sync.Mutex
	refresh map[string]time.Time
	tasks   map[string]*task
}

func (p *pending) poll(agent, project string) *protocol.Request {
	p.Lock()
	defer p.Unlock()
	for _, t := range p.tasks {
		if t.agent == agent && t.project == project && !t.taken {
			t.taken = true
			return &t.request
		}
	}
	return nil
}

func (p *pending) complete(agent string, q protocol.Request) error {
	p.Lock()
	defer p.Unlock()
	t := p.tasks[q.Key]
	if t == nil || !t.taken || agent != t.agent || t.project != q.Project || q.View == nil {
		return errors.New("invalid response")
	}
	delete(p.tasks, q.Key)
	t.answer <- *q.View
	return nil
}

func (p *pending) ask(agent string, q protocol.Request) (protocol.View, error) {
	q.Key = rand.Text()
	t := &task{request: q, agent: agent, project: q.Project, answer: make(chan protocol.View, 1)}
	p.Lock()
	if len(p.tasks) >= 32 {
		p.Unlock()
		return protocol.View{}, errors.New("too many pending requests")
	}
	p.tasks[q.Key] = t
	p.Unlock()
	defer func() { p.Lock(); delete(p.tasks, q.Key); p.Unlock() }()
	select {
	case v := <-t.answer:
		if v.Error != "" {
			return protocol.View{}, errors.New(v.Error)
		}
		return v, nil
	case <-time.After(35 * time.Second):
		return protocol.View{}, errors.New("adapter timeout, check the destination before retrying")
	}
}

func permission(db *sql.DB, agent string, q protocol.Request) (string, string, error) {
	var remote, project string
	err := db.QueryRow(`SELECT dst.agent,dst.project FROM chats src JOIN directory dst
 ON dst.id=? WHERE src.id=? AND src.agent=? AND (?<>'create' OR (dst.agent<>src.agent AND dst.archived=0))`,
		q.Target, q.Chat, agent, q.Action).Scan(&remote, &project)
	if err != nil {
		return "", "", errors.New("unknown chat or invalid creation target")
	}
	return remote, project, nil
}

func readable(db *sql.DB, owner, reader string) bool {
	var allowed bool
	return db.QueryRow("SELECT NOT EXISTS(SELECT 1 FROM history_blocks WHERE owner=? AND reader=?)", owner, reader).Scan(&allowed) == nil && allowed
}

func (p *pending) query(db *sql.DB, agent string, q protocol.Request) (protocol.Response, error) {
	var r protocol.Response
	digest, err := grantResult(db, &q)
	if err != nil {
		return r, err
	}
	remote, project, err := permission(db, agent, q)
	if err != nil {
		return r, err
	}
	q = protocol.Request{Action: q.Action, Chat: q.Chat, Target: q.Target, Text: q.Text, Title: q.Title, Offset: q.Offset, Project: project}
	switch q.Action {
	case "share":
		_, err = db.Exec("DELETE FROM history_blocks WHERE owner=? AND reader=?", q.Chat, q.Target)
		return r, err
	case "revoke":
		_, err = db.Exec("INSERT OR IGNORE INTO history_blocks VALUES(?,?)", q.Chat, q.Target)
		return r, err
	case "create":
		if strings.TrimSpace(q.Title) == "" || utf8.RuneCountInString(q.Title) > 100 || strings.ContainsAny(q.Title, "\r\n\x00\x1b") || strings.TrimSpace(q.Text) == "" || utf8.RuneCountInString(q.Text) > 4000 || strings.ContainsAny(q.Text, "\x00\x1b") {
			return r, errors.New("expected title (1–100) and prompt (1–4000)")
		}
		var senderTitle string
		if err := db.QueryRow("SELECT coalesce((SELECT title FROM titles WHERE id=?),'')", q.Chat).Scan(&senderTitle); err != nil {
			return r, err
		}
		// Reserve before dispatch, including on ambiguous delivery. A child can't
		// recursively create additional chats.
		now := time.Now().Unix()
		res, e := db.Exec(`INSERT INTO creations(sender,created)
  SELECT ?,? WHERE (SELECT count(*) FROM creations WHERE created>?)<5
  AND NOT EXISTS (SELECT 1 FROM creations WHERE (sender=? AND created>?) OR child=?)`, q.Chat, now, now-600, q.Chat, now-30, q.Chat)
		if e != nil {
			return r, e
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return r, errors.New("creation rate limit or nested creation denied")
		}
		key, _ := res.LastInsertId()
		// Only the broker knows the sender from peer credentials. The target
		// adapter cannot infer which of the other platforms requested the chat.
		q.Text = protocol.MessageBody(protocol.MessageLabel(agent, senderTitle), q.Text)
		v, e := p.ask(remote, q)
		if e != nil {
			return r, e
		}
		if !protocol.UUID.MatchString(v.ID) || v.ID == q.Target {
			return r, errors.New("invalid created chat ID")
		}
		tx, e := db.Begin()
		if e != nil {
			return r, e
		}
		defer tx.Rollback()
		_, e = route(tx, remote, protocol.Request{Action: "register", Chat: v.ID, Text: q.Title, Project: project}, now)
		if e != nil {
			return r, e
		}
		// The first reply may arrive before the client's next title refresh.
		if _, e = tx.Exec("INSERT INTO titles(id,title) VALUES(?,?) ON CONFLICT(id) DO NOTHING", v.ID, protocol.CleanTitle(q.Title)); e != nil {
			return r, e
		}
		if _, e = tx.Exec("UPDATE creations SET child=? WHERE id=?", v.ID, key); e != nil {
			return r, e
		}
		if v.State != "turn_failed" {
			if _, e = tx.Exec("INSERT INTO completions(child,title,ready) VALUES(?,?,?)", v.ID, protocol.CleanTitle(q.Title), now); e != nil {
				return r, e
			}
		}
		r.View = &v
		return r, tx.Commit()
	case "chat-status":
	case "read", "search", "result":
		if !readable(db, q.Target, q.Chat) {
			return r, fmt.Errorf("history access revoked for %s", q.Chat)
		}
		if len(q.Text) > 16000 || q.Offset < 0 || q.Action == "search" && strings.TrimSpace(q.Text) == "" {
			return r, errors.New("invalid offset or search term")
		}
	default:
		return r, errors.New("unsupported request")
	}
	if digest != "" {
		q.Action = "grant-result"
	}
	v, err := p.ask(remote, q)
	if err != nil {
		return r, err
	}
	if v.ID != q.Target {
		return r, errors.New("unexpected chat")
	}
	if q.Action == "chat-status" {
		v.Entries = nil
	} else if !readable(db, q.Target, q.Chat) {
		return r, errors.New("access revoked")
	}
	if digest != "" && (len(v.Entries) != 1 || v.Entries[0].Role != "assistant" || protocol.Fingerprint(v.Entries[0].Text) != digest) {
		return r, errors.New("the recorded result no longer matches the transcript")
	}
	r.View = &v
	return r, nil
}

func (p *pending) refreshIDs(db *sql.DB, agent, project string) []string {
	key := agent + "/" + project
	p.Lock()
	if time.Since(p.refresh[key]) < time.Minute {
		p.Unlock()
		return nil
	}
	p.refresh[key] = time.Now()
	p.Unlock()
	rows, err := db.Query("SELECT id FROM chats WHERE agent=? AND project=? AND id NOT IN (SELECT id FROM subagents)", agent, project)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if rows.Scan(&id) == nil {
			ids = append(ids, id)
		}
	}
	return ids
}
