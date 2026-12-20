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
CREATE TABLE IF NOT EXISTS review_starts(
 grant_id TEXT PRIMARY KEY REFERENCES grants(id) ON DELETE CASCADE, title TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS issued(
 sender TEXT, instruction TEXT, right_name TEXT, grant_id TEXT REFERENCES grants(id) ON DELETE CASCADE,
 PRIMARY KEY(sender,instruction,right_name));`

const grantWindow = 1800
const devGrantWindow = 8 * 3600
const oneShotPrefix = "Поручение на одну попытку. "

func devScope(scope string) bool {
	for _, root := range strings.Split(scope, ",") {
		if !strings.HasPrefix(root, protocol.Workspace()+"/") || protocol.ProtectedPath(root) {
			return false
		}
	}
	return true
}

func devGrant(q protocol.Request) bool {
	return q.DevRights() && devScope(q.Scope)
}

func windowFor(q protocol.Request) int64 {
	if devGrant(q) {
		return devGrantWindow
	}
	return grantWindow
}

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
	if len(q.Paths) > 0 && q.Rights != protocol.TaskEdit {
		return nil, errors.New("file lists require task-edit")
	}
	if len(q.Rights) > 128 {
		return nil, errors.New("invalid rights")
	}
	if !filepath.IsAbs(q.Scope) || filepath.Clean(q.Scope) != q.Scope || q.Scope == "/" || q.Scope == protocol.Workspace() || len(q.Scope) > 8192 || strings.ContainsAny(q.Scope, "\r\n\x00\x1b*?[]") {
		return nil, errors.New("expected a specific absolute project or file path")
	}
	rights := strings.Split(q.Rights, ",")
	slices.Sort(rights)
	repositories := q.RepositoryGrant()
	if repositories {
		if err := validateTaskPaths(q.Scope, q.Paths); err != nil {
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
	} else if strings.Contains(q.Scope, ",") || slices.Contains(rights, "gitea") ||
		(slices.Contains(rights, "commit") && slices.Contains(rights, "push")) {
		return nil, errors.New("expected task-edit or DEV repository rights on DEV repositories")
	}
	for i, right := range rights {
		if i > 0 && rights[i-1] == right {
			return nil, errors.New("duplicate right")
		}
		if repositories {
			continue
		}
		switch right {
		case protocol.TaskEdit:
			return nil, errors.New("task-edit cannot be combined with other rights")
		case "review", "edit":
		case "test", "build":
			if devScope(q.Scope) {
				continue
			}
			fallthrough
		case "sudo", "prod", "deploy", "delete", "commit", "push", "restart", "db", "config", "publish", "git-history", "network":
			if q.Action == "preflight" {
				continue
			}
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
	if protocol.ProtectedPath(q.Scope) && !slices.Contains(rights, "prod") {
		return nil, errors.New("missing prod right")
	}
	if q.Rights == "review" {
		if utf8.RuneCountInString(oneShotPrefix+q.Text) > 4000 {
			return nil, errors.New("review exceeds 4000 characters including the grant prefix")
		}
	} else if utf8.RuneCountInString(q.Text) > 1600 || strings.Contains(q.Text, "\n") {
		return nil, errors.New("expected a single-line task of at most 1600 characters")
	}
	if strings.TrimSpace(q.Text) != q.Text || q.Text == "" || strings.ContainsAny(q.Text, "\r\x00\x1b") {
		return nil, errors.New("expected one precise task")
	}
	if q.Action == "preflight" {
		return rights, nil
	}
	if len(q.Approval) > 8192 || strings.TrimSpace(q.Approval) == "" || strings.ContainsAny(q.Approval, "\x00\x1b") {
		return nil, protocol.ErrNoApproval
	}
	return rights, nil
}

// Have the source worker check its own client's records. Never accept a
// caller-supplied instruction ID, or return other chat content to the broker.
func (p *pending) delegate(db *sql.DB, agent string, q protocol.Request) (protocol.Response, error) {
	if q.Action != "preflight" {
		var helper bool
		if err := db.QueryRow("SELECT EXISTS(SELECT 1 FROM batch_children c JOIN creations a ON a.id=c.creation WHERE a.child=?)", q.Chat).Scan(&helper); err != nil {
			return protocol.Response{}, err
		}
		if helper {
			return protocol.Response{}, errors.New("helper cannot delegate")
		}
	}
	if q.Action == "create-review" && (q.Rights != "review" || !strings.HasPrefix(q.Scope, protocol.Workspace()+"/")) {
		return protocol.Response{}, errors.New("new chats only support review within the workspace")
	}
	rights, err := validateGrant(q)
	if err != nil {
		return protocol.Response{}, err
	}
	var project, peer, targetProject string
	if db.QueryRow(`SELECT src.project,dst.agent,dst.project FROM directory src JOIN directory dst ON dst.id=?
 WHERE src.id=? AND src.agent=? AND src.archived=0 AND dst.archived=0 AND src.agent<>dst.agent`, q.Target, q.Chat, agent).Scan(&project, &peer, &targetProject) != nil {
		return protocol.Response{}, errors.New("expected active chats on different platforms")
	}
	if q.Action == "preflight" {
		if !strings.HasPrefix(q.Scope, protocol.Workspace()+"/") || protocol.ProtectedPath(q.Scope) {
			return protocol.Response{}, errors.New("standalone preflight is limited to DEV paths")
		}
		return p.preflight(peer, targetProject, q)
	}
	proof, err := p.ask(agent, protocol.Request{Action: "verify", Project: project, Chat: q.Chat, Target: q.Chat, Approval: q.Approval, Rights: q.Rights})
	if err != nil {
		return protocol.Response{}, err
	}
	if _, err = p.preflight(peer, targetProject, q); err != nil {
		return protocol.Response{}, err
	}
	if proof.Question != "" && q.Rights == "review" {
		q.Approval = "Вопрос агента: " + proof.Question + "\nОтвет пользователя: " + q.Approval
	}
	if q.Action == "create-review" {
		if !validProof(q, proof, time.Now().Unix()) {
			return protocol.Response{}, protocol.ErrNoApproval
		}
		q.Project = targetProject
		return p.create(db, agent, peer, q, &proof)
	}
	return issue(db, agent, q, rights, proof, time.Now().Unix())
}

func issue(db *sql.DB, agent string, q protocol.Request, rights []string, proof protocol.View, now int64) (protocol.Response, error) {
	var r protocol.Response
	if !validProof(q, proof, now) {
		return r, protocol.ErrNoApproval
	}
	tx, err := db.Begin()
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	r, err = enqueueGrant(tx, agent, q, rights, proof, now)
	if err != nil {
		return r, err
	}
	if !devGrant(q) {
		for _, right := range rights {
			if right == protocol.TaskEdit {
				right = "edit"
			}
			if err = reserveRight(tx, q.Chat, proof.Instruction, right, r.Message.ID); err != nil {
				return r, err
			}
		}
	}
	return r, tx.Commit()
}

func validProof(q protocol.Request, proof protocol.View, now int64) bool {
	return proof.Error == "" && proof.ID == q.Chat && proof.Instruction != "" && proof.At <= now+5 && proof.At+windowFor(q) > now
}

func reserveRight(tx *sql.Tx, chat, instruction, right string, id any) error {
	res, err := tx.Exec("INSERT OR IGNORE INTO issued VALUES(?,?,?,?)", chat, instruction, right, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return errors.New("right already issued for this instruction")
	}
	return nil
}

func enqueueGrant(tx *sql.Tx, agent string, q protocol.Request, rights []string, proof protocol.View, now int64) (protocol.Response, error) {
	// An ordinary send must never be promoted to a grant, even on a retry.
	prefix := oneShotPrefix
	if q.Rights == protocol.TaskEdit {
		prefix = "Поручение на всю задачу на DEV. "
	}
	notification := protocol.Request{Action: "delegate", Chat: q.Chat, Target: q.Target, Text: prefix + q.Text}
	r, err := route(tx, agent, notification, now)
	if err != nil {
		return protocol.Response{}, err
	}
	id := r.Message.ID
	_, err = tx.Exec("INSERT INTO grants(id,rights,scope,task,approval,expires) VALUES(?,?,?,?,?,?)", id, strings.Join(rights, ","), q.Scope, q.Text, q.Approval, proof.At+windowFor(q))
	if err != nil {
		return protocol.Response{}, err
	}
	return r, nil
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
	if g.Rights == protocol.TaskEdit {
		if e := taskGuard(tx, q, &g, now); e != nil {
			return protocol.Response{}, e
		}
	}
	if q.Action == "grant" {
		return protocol.Response{Grant: &g}, nil
	}
	previous := g.State
	active := g.Rights == protocol.TaskEdit && previous == "active"
	if previous != "pending" && !active && !(previous == "claimed" && q.Action == "finish") {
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
		if q.Fingerprint != "" && len(q.Fingerprint) != 64 {
			return protocol.Response{}, errors.New("invalid grant boundary")
		}
		if (!active && previous != "claimed") || q.Chat != g.To || q.Offset < 0 {
			return protocol.Response{}, errors.New("only the recipient can finish accepted work")
		}
		g.State = "completed"
	default:
		return protocol.Response{}, errors.New("unknown grant action")
	}
	res, err := tx.Exec("UPDATE grants SET state=? WHERE id=? AND state=? AND (state<>'pending' OR expires>?)", g.State, g.ID, previous, now)
	if err != nil {
		return protocol.Response{}, err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return protocol.Response{}, errors.New("grant no longer available")
	}
	if q.Action == "finish" {
		_, err = tx.Exec(`INSERT INTO grant_results(grant_id,position,closed,ready,fingerprint)
 SELECT ?,?,?,?,? WHERE NOT EXISTS(SELECT 1 FROM history_blocks WHERE owner=? AND reader=?)`, g.ID, q.Offset, now, now, q.Fingerprint, g.To, g.From)
		if err != nil {
			return protocol.Response{}, err
		}
	}
	if q.Action == "cancel" {
		if _, err = tx.Exec("UPDATE messages SET state='expired' WHERE id=? AND state IN ('queued','leased')", g.ID); err != nil {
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

// The recipient checks its own filesystem and chat without receiving the
// task text or approval. A preflight never reserves an instruction or a right.
func (p *pending) preflight(peer, project string, q protocol.Request) (protocol.Response, error) {
	v, err := p.ask(peer, protocol.Request{Action: "preflight", Project: project, Chat: q.Target, Target: q.Target, Rights: q.Rights, Scope: q.Scope, Paths: q.Paths})
	if err != nil {
		return protocol.Response{}, err
	}
	if v.ID != q.Target {
		return protocol.Response{}, errors.New("recipient unavailable")
	}
	return protocol.Response{View: &protocol.View{ID: q.Target, State: "ready"}}, nil
}

func listGrants(tx *sql.Tx, chat string, now int64) (protocol.Response, error) {
	var r protocol.Response
	rows, err := tx.Query(`SELECT g.id,m.sender,m.dest,g.rights,g.scope,g.task,g.state,
 CASE WHEN g.state='pending' THEN g.expires ELSE 0 END
 FROM grants g JOIN messages m ON g.id=m.id WHERE (m.sender=? OR m.dest=?) AND
 ((g.state='pending' AND g.expires>? AND m.state<>'expired') OR g.state='active'
 OR (g.state='claimed' AND NOT EXISTS(SELECT 1 FROM messages r WHERE r.parent=g.id)))
 ORDER BY m.rowid DESC`, chat, chat, now)
	if err != nil {
		return r, err
	}
	defer rows.Close()
	for rows.Next() {
		var g protocol.Grant
		if err = rows.Scan(&g.ID, &g.From, &g.To, &g.Rights, &g.Scope, &g.Task, &g.State, &g.Expires); err != nil {
			return r, err
		}
		r.Grants = append(r.Grants, g)
	}
	return r, rows.Err()
}
