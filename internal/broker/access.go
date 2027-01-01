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
	target  actor
	project string
	answer  chan protocol.View
	taken   bool
}

const (
	missingReprobeInterval = 15 * time.Minute
	missingReprobeBatch    = 25
)

// Read requests and results live only for the duration of the foreground CLI
// request. Never replay a creation after a timeout or broker restart.
type pending struct {
	sync.Mutex
	refresh       map[string]time.Time
	reprobe       map[string]time.Time
	reprobeCursor map[string]string
	tasks         map[string]*task
}

func (p *pending) poll(target actor, project string) *protocol.Request {
	p.Lock()
	defer p.Unlock()
	for _, t := range p.tasks {
		if t.target == target && t.project == project && !t.taken {
			t.taken = true
			return &t.request
		}
	}
	return nil
}

func (p *pending) complete(who actor, q protocol.Request) error {
	p.Lock()
	defer p.Unlock()
	t := p.tasks[q.Key]
	if t == nil || !t.taken || who != t.target || t.project != q.Project || q.View == nil {
		return errors.New("invalid response")
	}
	delete(p.tasks, q.Key)
	t.answer <- *q.View
	return nil
}

func (p *pending) ask(target actor, q protocol.Request) (protocol.View, error) {
	q.Key = rand.Text()
	t := &task{request: q, target: target, project: q.Project, answer: make(chan protocol.View, 1)}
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

func permission(db *sql.DB, who actor, q protocol.Request) (actor, string, error) {
	var remote actor
	var project string
	err := db.QueryRow(`SELECT dst.agent,dst.node,dst.project FROM chats src JOIN directory dst
 ON dst.id=? WHERE src.id=? AND src.agent=? AND src.node=?
 AND (?<>'create' OR (dst.agent<>src.agent OR dst.node<>src.node))`,
		q.Target, q.Chat, who.agent, who.node, q.Action).Scan(&remote.agent, &remote.node, &project)
	if err != nil {
		return actor{}, "", errors.New("unknown chat or invalid creation target")
	}
	return remote, project, nil
}

func readable(db *sql.DB, owner, reader string) bool {
	var allowed bool
	return db.QueryRow("SELECT NOT EXISTS(SELECT 1 FROM history_blocks WHERE owner=? AND reader=?)", owner, reader).Scan(&allowed) == nil && allowed
}

func (p *pending) query(db *sql.DB, who actor, q protocol.Request) (protocol.Response, error) {
	var r protocol.Response
	remote, project, err := permission(db, who, q)
	if err != nil {
		return r, err
	}
	q = protocol.Request{Action: q.Action, Chat: q.Chat, Target: q.Target, Text: q.Text, Title: q.Title, Model: q.Model, Effort: q.Effort, Offset: q.Offset, Project: project}
	switch q.Action {
	case "share":
		_, err = db.Exec("DELETE FROM history_blocks WHERE owner=? AND reader=?", q.Chat, q.Target)
		return r, err
	case "revoke":
		_, err = db.Exec("INSERT OR IGNORE INTO history_blocks VALUES(?,?)", q.Chat, q.Target)
		return r, err
	case "create":
		return p.create(db, who, remote, q)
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
	r.View = &v
	return r, nil
}

func (p *pending) archive(db *sql.DB, who actor, q protocol.Request, now int64) (protocol.Response, error) {
	var remote actor
	var project string
	err := db.QueryRow(`SELECT dst.agent,dst.node,dst.project FROM chats src JOIN directory dst ON dst.id=?
 WHERE src.id=? AND src.agent=? AND src.node=? AND dst.agent IN (?,?)`,
		q.Target, q.Chat, who.agent, who.node, protocol.Antigravity, protocol.Codex).Scan(&remote.agent, &remote.node, &project)
	if err == nil {
		v, err := p.ask(remote, protocol.Request{Action: q.Action, Chat: q.Chat, Target: q.Target, Project: project})
		if err != nil {
			return protocol.Response{}, err
		}
		if v.ID != q.Target {
			return protocol.Response{}, errors.New("unexpected chat")
		}
	}
	return handle(db, who, q, now)
}

func (p *pending) refreshIDs(db *sql.DB, who actor, project string) []string {
	key := who.agent + "/" + who.node + "/" + project
	now := time.Now()
	p.Lock()
	if p.refresh == nil {
		p.refresh = map[string]time.Time{}
	}
	if now.Sub(p.refresh[key]) < time.Minute {
		p.Unlock()
		return nil
	}
	p.refresh[key] = now
	if p.reprobe == nil {
		p.reprobe = map[string]time.Time{}
	}
	if p.reprobeCursor == nil {
		p.reprobeCursor = map[string]string{}
	}
	doReprobe := now.Sub(p.reprobe[key]) >= missingReprobeInterval
	cursor := p.reprobeCursor[key]
	if doReprobe {
		p.reprobe[key] = now
	}
	p.Unlock()
	rows, err := db.Query("SELECT c.id FROM chats c LEFT JOIN visibility v ON v.id=c.id WHERE c.agent=? AND c.node=? AND c.project=? AND coalesce(v.misses,0)<2 AND c.id NOT IN (SELECT id FROM subagents)", who.agent, who.node, project)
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
	if !doReprobe {
		return ids
	}
	mrows, err := db.Query(`SELECT c.id FROM chats c JOIN visibility v ON v.id=c.id
 WHERE c.agent=? AND c.node=? AND c.project=? AND v.misses>=2 AND c.id>? AND c.id NOT IN (SELECT id FROM subagents)
 ORDER BY c.id ASC LIMIT ?`, who.agent, who.node, project, cursor, missingReprobeBatch)
	if err != nil {
		return ids
	}
	defer mrows.Close()
	var probed []string
	for mrows.Next() {
		var id string
		if mrows.Scan(&id) == nil {
			probed = append(probed, id)
		}
	}
	p.Lock()
	if len(probed) < missingReprobeBatch {
		p.reprobeCursor[key] = ""
	} else {
		p.reprobeCursor[key] = probed[len(probed)-1]
	}
	p.Unlock()
	return append(ids, probed...)
}
