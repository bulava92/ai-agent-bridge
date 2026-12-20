package broker

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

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
	q = protocol.Request{Action: q.Action, Chat: q.Chat, Target: q.Target, Text: q.Text, Title: q.Title, Model: q.Model, Offset: q.Offset, Project: project}
	switch q.Action {
	case "share":
		_, err = db.Exec("DELETE FROM history_blocks WHERE owner=? AND reader=?", q.Chat, q.Target)
		return r, err
	case "revoke":
		_, err = db.Exec("INSERT OR IGNORE INTO history_blocks VALUES(?,?)", q.Chat, q.Target)
		return r, err
	case "create":
		return p.create(db, agent, remote, q, nil)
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
