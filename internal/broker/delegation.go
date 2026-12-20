package broker

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"mandarin/internal/protocol"
)

const grantSchema = `
CREATE TABLE IF NOT EXISTS grants(
 id TEXT PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE,
 rights TEXT NOT NULL, scope TEXT NOT NULL, task TEXT NOT NULL, approval TEXT NOT NULL,
 expires INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'pending');
CREATE TABLE IF NOT EXISTS issued(
 sender TEXT, instruction TEXT, right_name TEXT, grant_id TEXT REFERENCES grants(id) ON DELETE CASCADE,
 PRIMARY KEY(sender,instruction,right_name));`

const grantWindow = 1800

// A sensitive operation must be a full line or an explicitly quoted
// instruction. A word cut from the middle of an approval is insufficient.
func explicitOperation(approval, task string) bool {
	if len(strings.Fields(task)) < 2 || strings.ContainsAny(task, ";&|") {
		return false
	}
	for _, line := range strings.Split(approval, "\n") {
		if strings.TrimSpace(line) == task {
			return true
		}
	}
	for _, pair := range [][2]string{{"«", "»"}, {"`", "`"}, {"\"", "\""}} {
		if !strings.Contains(task, pair[0]) && !strings.Contains(task, pair[1]) && strings.Contains(approval, pair[0]+task+pair[1]) {
			return true
		}
	}
	return false
}

func validateGrant(q protocol.Request) ([]string, error) {
	if len(q.Rights) > 128 {
		return nil, errors.New("invalid rights")
	}
	if !filepath.IsAbs(q.Scope) || filepath.Clean(q.Scope) != q.Scope || q.Scope == "/" || q.Scope == protocol.Workspace() || len(q.Scope) > 512 || strings.ContainsAny(q.Scope, "\r\n\x00\x1b*?[]") {
		return nil, errors.New("expected a specific absolute project or file path")
	}
	rights := strings.Split(q.Rights, ",")
	slices.Sort(rights)
	for i, right := range rights {
		if i > 0 && rights[i-1] == right {
			return nil, errors.New("duplicate right")
		}
		switch right {
		case protocol.TaskEdit:
			if len(rights) != 1 {
				return nil, errors.New("task-edit cannot be combined with other rights")
			}
			if err := validateTaskPaths(q.Scope, nil); err != nil {
				return nil, err
			}
			// Reject an ordinary nested directory before consuming the approval.
			for _, root := range strings.Split(q.Scope, ",") {
				if filepath.Dir(root) != protocol.Workspace() {
					if err := protocol.CheckTaskRoot(root); err != nil {
						return nil, err
					}
				}
			}
		case "review", "edit":
		case "test", "build", "sudo", "prod", "deploy", "delete", "commit", "push", "restart", "db", "config", "publish", "git-history", "network":
			// The sender cannot rephrase a privileged operation or add shell steps.
			if !explicitOperation(q.Approval, q.Text) {
				return nil, errors.New("quote one explicitly approved operation verbatim")
			}
			if (right == "prod" || right == "sudo") && !strings.Contains(strings.ToLower(q.Approval), right) {
				return nil, errors.New("sudo and PROD must be named explicitly")
			}
		default:
			return nil, errors.New("unknown right")
		}
	}
	if slices.Contains(rights, "commit") && slices.Contains(rights, "push") {
		return nil, errors.New("commit and push require separate grants")
	}
	if protocol.ProtectedPath(q.Scope) && !slices.Contains(rights, "prod") {
		return nil, errors.New("missing prod right")
	}
	if strings.TrimSpace(q.Text) != q.Text || q.Text == "" || utf8.RuneCountInString(q.Text) > 1600 || strings.ContainsAny(q.Text, "\r\n\x00\x1b") {
		return nil, errors.New("expected one precise task")
	}
	if len(q.Approval) > 8192 || strings.TrimSpace(q.Approval) == "" || strings.ContainsAny(q.Approval, "\x00\x1b") {
		return nil, protocol.ErrNoApproval
	}
	return rights, nil
}

// Have the source worker check its own client's records. Never accept a
// caller-supplied instruction ID, or return other chat content to the broker.
func (p *pending) delegate(db *sql.DB, agent string, q protocol.Request) (protocol.Response, error) {
	rights, err := validateGrant(q)
	if err != nil {
		return protocol.Response{}, err
	}
	var project string
	if db.QueryRow("SELECT project FROM directory WHERE id=? AND agent=? AND archived=0", q.Chat, agent).Scan(&project) != nil {
		return protocol.Response{}, errors.New("inactive sender")
	}
	proof, err := p.ask(agent, protocol.Request{Action: "verify", Project: project, Chat: q.Chat, Target: q.Chat, Approval: q.Approval, Rights: q.Rights})
	if err != nil {
		return protocol.Response{}, err
	}
	return issue(db, agent, q, rights, proof, time.Now().Unix())
}

func issue(db *sql.DB, agent string, q protocol.Request, rights []string, proof protocol.View, now int64) (protocol.Response, error) {
	var r protocol.Response
	if proof.Error != "" || proof.ID != q.Chat || proof.Instruction == "" || proof.At > now+5 || proof.At+grantWindow <= now {
		return r, protocol.ErrNoApproval
	}
	tx, err := db.Begin()
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	// An ordinary send must never be promoted to a grant, even on a retry.
	prefix := "Поручение на одну попытку. "
	if q.Rights == protocol.TaskEdit {
		prefix = "Поручение на всю задачу на DEV. "
	}
	notification := protocol.Request{Action: "delegate", Chat: q.Chat, Target: q.Target, Text: prefix + q.Text}
	r, err = route(tx, agent, notification, now)
	if err != nil {
		return protocol.Response{}, err
	}
	id := r.Message.ID
	_, err = tx.Exec("INSERT INTO grants(id,rights,scope,task,approval,expires) VALUES(?,?,?,?,?,?)", id, strings.Join(rights, ","), q.Scope, q.Text, q.Approval, proof.At+grantWindow)
	if err != nil {
		return protocol.Response{}, err
	}
	for _, right := range rights {
		// One instruction cannot fund both a one-shot and a task edit.
		if right == protocol.TaskEdit {
			right = "edit"
		}
		res, e := tx.Exec("INSERT OR IGNORE INTO issued VALUES(?,?,?,?)", q.Chat, proof.Instruction, right, id)
		if e != nil {
			return protocol.Response{}, e
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return protocol.Response{}, errors.New("right already issued for this instruction")
		}
	}
	return r, tx.Commit()
}

func grantAction(tx *sql.Tx, q protocol.Request, now int64) (protocol.Response, error) {
	var g protocol.Grant
	var delivery string
	err := tx.QueryRow(`SELECT g.id,m.sender,m.dest,g.rights,g.scope,g.task,g.approval,g.expires,g.state,m.state
 FROM grants g JOIN messages m ON g.id=m.id WHERE g.id=? AND (m.dest=? OR m.sender=?)`, q.Target, q.Chat, q.Chat).
		Scan(&g.ID, &g.From, &g.To, &g.Rights, &g.Scope, &g.Task, &g.Approval, &g.Expires, &g.State, &delivery)
	if err != nil {
		return protocol.Response{}, errors.New("no grant for this chat")
	}
	if g.State == "pending" && g.Expires <= now {
		g.State = "expired"
	}
	if g.State == "active" {
		g.Expires = 0
	}
	if q.Action == "grant" {
		return protocol.Response{Grant: &g}, nil
	}
	previous := g.State
	active := g.Rights == protocol.TaskEdit && previous == "active"
	if previous != "pending" && !active {
		return protocol.Response{}, fmt.Errorf("grant is %s", previous)
	}
	switch q.Action {
	case "claim", "check":
		if q.Chat != g.To || q.Scope != g.Scope || q.Rights != g.Rights {
			return protocol.Response{}, errors.New("recipient, rights or scope mismatch")
		}
		var n int
		if tx.QueryRow("SELECT count(*) FROM directory WHERE id IN (?,?) AND archived=0", g.From, g.To).Scan(&n) != nil || n != 2 {
			return protocol.Response{}, errors.New("inactive participant")
		}
		if q.Action == "check" {
			if !active || len(q.Paths) == 0 {
				return protocol.Response{}, errors.New("expected an active task and files")
			}
			if err := validateTaskPaths(g.Scope, q.Paths); err != nil {
				return protocol.Response{}, err
			}
			g.Allowed = true
			return protocol.Response{Grant: &g}, nil
		}
		if previous != "pending" || q.Text != g.Task {
			return protocol.Response{}, errors.New("expected a matching pending grant")
		}
		if delivery != "delivered" && delivery != "leased" {
			return protocol.Response{}, errors.New("grant not delivered")
		}
		g.State = "claimed"
		if g.Rights == protocol.TaskEdit {
			g.State = "active"
			g.Expires = 0
		}
		g.Accepted = true
	case "cancel":
		if q.Chat != g.From {
			return protocol.Response{}, errors.New("only the sender may cancel")
		}
		g.State = "cancelled"
	case "finish":
		if !active || q.Chat != g.To {
			return protocol.Response{}, errors.New("only the recipient can finish an active task")
		}
		g.State = "completed"
	default:
		return protocol.Response{}, errors.New("unknown grant action")
	}
	res, err := tx.Exec("UPDATE grants SET state=? WHERE id=? AND state=? AND (state='active' OR expires>?)", g.State, g.ID, previous, now)
	if err != nil {
		return protocol.Response{}, err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return protocol.Response{}, errors.New("grant no longer available")
	}
	if q.Action == "cancel" {
		if _, err = tx.Exec("UPDATE messages SET state='expired' WHERE id=? AND state='queued'", g.ID); err != nil {
			return protocol.Response{}, err
		}
	}
	return protocol.Response{Grant: &g}, nil
}

// A task is bound to explicit DEV checkouts. Compare complete path components
// before asking the recipient to inspect any part of its filesystem.
func validateTaskPaths(scope string, files []string) error {
	roots := strings.Split(scope, ",")
	for i, root := range roots {
		overlap := slices.ContainsFunc(roots[:i], func(other string) bool {
			return root == other || strings.HasPrefix(root, other+"/") || strings.HasPrefix(other, root+"/")
		})
		if overlap || !strings.HasPrefix(root, protocol.Workspace()+"/") || filepath.Clean(root) != root || protocol.ProtectedPath(root) ||
			strings.Contains(root+"/", "/.git/") || strings.HasPrefix(filepath.Base(root), ".") || strings.ContainsAny(root, " *?[]\\\t\r\n\x00\x1b") {
			return errors.New("expected distinct DEV repositories under MANDARIN_WORKSPACE")
		}
	}
	for _, path := range files {
		if filepath.Clean(path) != path || strings.ContainsAny(path, "\r\n\x00\x1b*?[]") || strings.Contains(path+"/", "/.git/") ||
			!slices.ContainsFunc(roots, func(root string) bool { return strings.HasPrefix(path, root+"/") }) {
			return errors.New("file outside the delegated task")
		}
	}
	return nil
}

// The recipient checks the filesystem. Re-read the grant inside handle after
// the worker responds, so cancellation while it was checking wins.
func (p *pending) checkScope(db *sql.DB, agent string, q protocol.Request) (protocol.Response, error) {
	var project, scope, rights string
	err := db.QueryRow(`SELECT c.project,g.scope,g.rights FROM grants g JOIN messages m ON m.id=g.id JOIN directory c ON c.id=m.dest
 WHERE g.id=? AND m.dest=? AND c.agent=? AND c.archived=0 AND
 ((?='claim' AND g.state='pending' AND g.expires>? AND g.scope=? AND g.rights=? AND g.task=?)
 OR (?='check' AND g.state='active' AND g.rights=?))`, q.Target, q.Chat, agent, q.Action, time.Now().Unix(), q.Scope, q.Rights, q.Text, q.Action, protocol.TaskEdit).Scan(&project, &scope, &rights)
	if err != nil {
		return protocol.Response{}, errors.New("no matching grant for this recipient")
	}
	q.Scope, q.Rights = scope, rights
	if q.Action == "check" {
		if len(q.Paths) == 0 {
			return protocol.Response{}, errors.New("expected files to check")
		}
		if err := validateTaskPaths(scope, q.Paths); err != nil {
			return protocol.Response{}, err
		}
	} else {
		q.Paths = nil
	}
	checked, err := p.ask(agent, protocol.Request{Action: "check-scope", Chat: q.Chat, Target: q.Chat, Project: project, Scope: scope, Rights: rights, Paths: q.Paths})
	if err != nil {
		return protocol.Response{}, err
	}
	if checked.ID != q.Chat {
		return protocol.Response{}, errors.New("scope check failed")
	}
	return handle(db, agent, q, time.Now().Unix())
}
