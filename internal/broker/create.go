package broker

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"mandarin/internal/protocol"
)

const modelSchema = `CREATE TABLE IF NOT EXISTS chat_models(chat_id TEXT PRIMARY KEY REFERENCES chats(id), model TEXT NOT NULL);`

func (p *pending) create(db *sql.DB, who, remote actor, q protocol.Request) (protocol.Response, error) {
	var r protocol.Response
	if strings.TrimSpace(q.Title) == "" || utf8.RuneCountInString(q.Title) > 100 || strings.ContainsAny(q.Title, "\r\n\x00\x1b") || strings.TrimSpace(q.Text) == "" || utf8.RuneCountInString(q.Text) > 4000 || strings.ContainsAny(q.Text, "\x00\x1b") {
		return r, errors.New("expected title (1–100) and prompt (1–4000)")
	}
	if err := p.checkModel(remote, &q); err != nil {
		return r, err
	}
	// Reserve before dispatch, including on ambiguous delivery.
	key, e := reserveCreation(db, q.Chat, time.Now().Unix())
	if e != nil {
		return r, e
	}
	v, e := p.startChat(db, who, remote, q)
	if e != nil {
		return r, e
	}
	tx, e := db.Begin()
	if e != nil {
		return r, e
	}
	defer tx.Rollback()
	if e = bindChat(tx, remote, q, key, v); e != nil {
		return r, e
	}
	v.Model = q.Model
	v.Effort = q.Effort
	r.View = &v
	return r, tx.Commit()
}

func reserveCreation(db *sql.DB, sender string, now int64) (int64, error) {
	tx, err := db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	limitMin := protocol.PositiveIntSetting("MANDARIN_CREATE_LIMIT_MINUTE", 6)
	var nextMin int64
	if err := tx.QueryRow(`SELECT coalesce((SELECT created+60 FROM creations
		WHERE sender=? AND created>? ORDER BY created DESC LIMIT 1 OFFSET ?), 0)`,
		sender, now-60, limitMin-1).Scan(&nextMin); err != nil {
		return 0, err
	}
	if nextMin > now {
		return 0, fmt.Errorf("creation rate limit reached (minute); retry after %ds", nextMin-now)
	}
	limit10m := protocol.PositiveIntSetting("MANDARIN_CREATE_LIMIT_10M", 20)
	var next10m int64
	if err := tx.QueryRow(`SELECT coalesce((SELECT created+600 FROM creations
		WHERE sender=? AND created>? ORDER BY created DESC LIMIT 1 OFFSET ?), 0)`,
		sender, now-600, limit10m-1).Scan(&next10m); err != nil {
		return 0, err
	}
	if next10m > now {
		return 0, fmt.Errorf("creation rate limit reached (10m); retry after %ds", next10m-now)
	}
	limitGlobal := protocol.PositiveIntSetting("MANDARIN_CREATE_LIMIT_GLOBAL_10M", 40)
	var nextGlobal int64
	if err := tx.QueryRow(`SELECT coalesce((SELECT created+600 FROM creations
		WHERE created>? ORDER BY created DESC LIMIT 1 OFFSET ?), 0)`,
		now-600, limitGlobal-1).Scan(&nextGlobal); err != nil {
		return 0, err
	}
	if nextGlobal > now {
		return 0, fmt.Errorf("creation rate limit reached (global); retry after %ds", nextGlobal-now)
	}
	res, err := tx.Exec("INSERT INTO creations(sender,created) VALUES(?,?)", sender, now)
	if err != nil {
		return 0, err
	}
	key, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return key, nil
}

func (p *pending) checkModel(remote actor, q *protocol.Request) error {
	if remote.agent == protocol.Antigravity && q.Model == "" {
		q.Model = protocol.Setting("MANDARIN_AGY_DEFAULT_MODEL", "")
	}
	if q.Model != "" && !protocol.ModelID.MatchString(q.Model) {
		return errors.New("invalid model ID")
	}
	if q.Effort != "" {
		if !protocol.EffortLevel.MatchString(q.Effort) {
			return errors.New("invalid reasoning effort")
		}
		if remote.agent != protocol.Codex {
			return errors.New("reasoning effort is only supported for Codex")
		}
	}
	if (q.Model != "" && remote.agent != protocol.DeepSeek) || q.Effort != "" {
		checked, err := p.ask(remote, protocol.Request{Action: "check-model", Project: q.Project, Target: q.Target, Chat: q.Chat, Model: q.Model, Effort: q.Effort})
		if err != nil {
			return err
		}
		if q.Model != "" && checked.Model != q.Model {
			return errors.New("unconfirmed model")
		}
		if q.Effort != "" && checked.Effort != q.Effort {
			return errors.New("unconfirmed reasoning effort")
		}
	}
	return nil
}

func (p *pending) startChat(db *sql.DB, who, remote actor, q protocol.Request) (protocol.View, error) {
	start := protocol.Request{Action: "create", Project: q.Project, Target: q.Target, Chat: q.Chat, Title: q.Title, Model: q.Model, Effort: q.Effort}
	var senderTitle string
	if err := db.QueryRow("SELECT coalesce((SELECT title FROM titles WHERE id=?),'')", q.Chat).Scan(&senderTitle); err != nil {
		return protocol.View{}, err
	}
	start.Text = protocol.MessageBody(protocol.MessageLabelForNode(who.agent, who.node, senderTitle), q.Text)
	v, e := p.ask(remote, start)
	if e != nil {
		return protocol.View{}, e
	}
	if !protocol.UUID.MatchString(v.ID) || v.ID == q.Target || v.ID == q.Chat {
		return protocol.View{}, errors.New("invalid created chat ID")
	}
	return v, nil
}

func bindChat(tx *sql.Tx, remote actor, q protocol.Request, key int64, v protocol.View) error {
	now := time.Now().Unix()
	_, e := route(tx, remote, protocol.Request{Action: "register", Chat: v.ID, Text: q.Title, Project: q.Project}, now)
	if e != nil {
		return e
	}
	// The first reply may arrive before the client's next title refresh.
	if _, e = tx.Exec("INSERT INTO titles(id,title) VALUES(?,?) ON CONFLICT(id) DO NOTHING", v.ID, protocol.CleanTitle(q.Title)); e != nil {
		return e
	}
	if _, e = tx.Exec("UPDATE creations SET child=? WHERE id=?", v.ID, key); e != nil {
		return e
	}
	if v.State != "turn_failed" {
		if _, e = tx.Exec("INSERT INTO completions(child,title,ready) VALUES(?,?,?)", v.ID, protocol.CleanTitle(q.Title), now); e != nil {
			return e
		}
	}
	if remote.agent == protocol.DeepSeek && q.Model != "" {
		if _, e = tx.Exec("INSERT INTO chat_models VALUES(?,?)", v.ID, q.Model); e != nil {
			return e
		}
	}
	return nil
}
