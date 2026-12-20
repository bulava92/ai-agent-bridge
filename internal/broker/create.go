package broker

import (
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"mandarin/internal/protocol"
)

const modelSchema = `CREATE TABLE IF NOT EXISTS chat_models(chat_id TEXT PRIMARY KEY REFERENCES chats(id), model TEXT NOT NULL);`

// Only the ordinary create path sends the prompt before the new UUID is known.
func (p *pending) create(db *sql.DB, agent, remote string, q protocol.Request, proof *protocol.View) (protocol.Response, error) {
	var r protocol.Response
	if strings.TrimSpace(q.Title) == "" || utf8.RuneCountInString(q.Title) > 100 || strings.ContainsAny(q.Title, "\r\n\x00\x1b") || strings.TrimSpace(q.Text) == "" || utf8.RuneCountInString(q.Text) > 4000 || strings.ContainsAny(q.Text, "\x00\x1b") {
		return r, errors.New("expected title (1–100) and prompt (1–4000)")
	}
	if remote == protocol.Antigravity && q.Model == "" {
		q.Model = protocol.Setting("MANDARIN_AGY_DEFAULT_MODEL", "")
	}
	if q.Model != "" && !protocol.ModelID.MatchString(q.Model) {
		return r, errors.New("invalid model ID")
	}
	project := q.Project
	// No creation can start during this read-only check. Only reserve the
	// user's one-shot review after the remote catalog accepts the model.
	if q.Model != "" && remote != protocol.DeepSeek {
		checked, err := p.ask(remote, protocol.Request{Action: "check-model", Project: project, Target: q.Target, Chat: q.Chat, Model: q.Model})
		if err != nil {
			return r, err
		}
		if checked.Model != q.Model {
			return r, errors.New("unconfirmed model")
		}
	}
	// Reserve before dispatch, including on ambiguous delivery. A child can't
	// recursively create additional chats.
	now := time.Now().Unix()
	reserve, e := db.Begin()
	if e != nil {
		return r, e
	}
	defer reserve.Rollback()
	res, e := reserve.Exec(`INSERT INTO creations(sender,created)
  SELECT ?,? WHERE (SELECT count(*) FROM creations WHERE created>?)<5
  AND NOT EXISTS (SELECT 1 FROM creations WHERE (sender=? AND created>?) OR child=?)`, q.Chat, now, now-600, q.Chat, now-30, q.Chat)
	if e != nil {
		return r, e
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return r, errors.New("creation rate limit or nested creation denied")
	}
	key, _ := res.LastInsertId()
	// The session hook may register the new UUID while the adapter runs.
	// Reject chats that were already registered before we asked it to create one.
	var lastChat int64
	if proof != nil {
		if e = reserve.QueryRow("SELECT coalesce(max(rowid),0) FROM chats").Scan(&lastChat); e != nil {
			return r, e
		}
		if e = reserveRight(reserve, q.Chat, proof.Instruction, "review", nil); e != nil {
			return r, e
		}
	}
	if e = reserve.Commit(); e != nil {
		return r, e
	}
	start := protocol.Request{Action: "create", Project: project, Target: q.Target, Chat: q.Chat, Title: q.Title, Model: q.Model}
	if proof == nil {
		var senderTitle string
		if err := db.QueryRow("SELECT coalesce((SELECT title FROM titles WHERE id=?),'')", q.Chat).Scan(&senderTitle); err != nil {
			return r, err
		}
		start.Text = protocol.MessageBody(protocol.MessageLabel(agent, senderTitle), q.Text)
	} else {
		start.Action = "prepare-review"
	}
	v, e := p.ask(remote, start)
	if e != nil {
		return r, e
	}
	if !protocol.UUID.MatchString(v.ID) || v.ID == q.Target || v.ID == q.Chat || v.State == "turn_failed" && proof != nil {
		return r, errors.New("invalid created chat ID")
	}
	tx, e := db.Begin()
	if e != nil {
		return r, e
	}
	defer tx.Rollback()
	if proof != nil {
		var existing bool
		if e = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM chats WHERE id=? AND rowid<=?)", v.ID, lastChat).Scan(&existing); e != nil {
			return r, e
		}
		if existing {
			return r, errors.New("review requires a new chat")
		}
	}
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
	if proof != nil {
		q.Target = v.ID
		now = time.Now().Unix()
		if proof.At+grantWindow <= now {
			return r, protocol.ErrNoApproval
		}
		grant, err := enqueueGrant(tx, agent, q, []string{"review"}, *proof, now)
		if err != nil {
			return r, err
		}
		id := grant.Message.ID
		res, err := tx.Exec("UPDATE issued SET grant_id=? WHERE sender=? AND instruction=? AND right_name='review' AND grant_id IS NULL", id, q.Chat, proof.Instruction)
		if err != nil {
			return r, err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return r, errors.New("missing review reservation")
		}
		if remote != protocol.Antigravity {
			if _, err = tx.Exec("INSERT INTO review_starts(grant_id,title) VALUES(?,?)", id, q.Title); err != nil {
				return r, err
			}
		}
		v = protocol.View{ID: v.ID, Title: q.Title, State: "queued", GrantID: id}
	} else if v.State != "turn_failed" {
		if _, e = tx.Exec("INSERT INTO completions(child,title,ready) VALUES(?,?,?)", v.ID, protocol.CleanTitle(q.Title), now); e != nil {
			return r, e
		}
	}
	if remote == protocol.DeepSeek && q.Model != "" {
		if _, e = tx.Exec("INSERT INTO chat_models VALUES(?,?)", v.ID, q.Model); e != nil {
			return r, e
		}
	}
	v.Model = q.Model
	r.View = &v
	return r, tx.Commit()
}
