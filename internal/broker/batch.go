package broker

import (
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"mandarin/internal/protocol"
)

// Store the plan digest, not a second copy of user approvals or task text.
// A crash cannot prove whether a remote launch occurred. Never replay it.
const batchSchema = `
 CREATE TABLE IF NOT EXISTS batches(
 id TEXT PRIMARY KEY, owner TEXT NOT NULL, request_key TEXT NOT NULL, plan TEXT NOT NULL,
 parent TEXT UNIQUE, cancelled INTEGER NOT NULL DEFAULT 0, UNIQUE(owner,request_key));
 CREATE TABLE IF NOT EXISTS batch_children(
 batch TEXT REFERENCES batches(id), slot INTEGER, creation INTEGER UNIQUE REFERENCES creations(id),
 scope TEXT NOT NULL, grant_id TEXT UNIQUE, state TEXT NOT NULL, PRIMARY KEY(batch,slot));
 UPDATE batch_children SET state='unknown' WHERE state='launching';
 UPDATE batch_children SET state='skipped' WHERE state='reserved';`

var batchKey = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,119}$`)

func batchStatus(tx *sql.Tx, chat, key string) (protocol.Response, error) {
	var b protocol.Batch
	err := tx.QueryRow("SELECT id,request_key,coalesce(parent,''),cancelled FROM batches WHERE owner=? AND request_key=?", chat, key).Scan(&b.ID, &b.Key, &b.Parent, &b.Cancelled)
	if err != nil {
		return protocol.Response{}, errors.New("no batch for this chat and key")
	}
	rows, err := tx.Query(`SELECT c.slot,c.scope,coalesce(a.child,''),coalesce(c.grant_id,''),
 CASE WHEN g.state='pending' AND g.expires<=? THEN 'expired' ELSE coalesce(g.state,c.state) END
 FROM batch_children c JOIN creations a ON c.creation=a.id LEFT JOIN grants g ON g.id=c.grant_id
 WHERE c.batch=? ORDER BY c.slot`, time.Now().Unix(), b.ID)
	if err != nil {
		return protocol.Response{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var child protocol.Child
		if err = rows.Scan(&child.Slot, &child.Scope, &child.Chat, &child.Grant, &child.State); err != nil {
			return protocol.Response{}, err
		}
		b.Children = append(b.Children, child)
	}
	return protocol.Response{Batch: &b}, rows.Err()
}

func batchPlan(q protocol.Request) (string, error) {
	if len(q.Parts) < 2 || len(q.Parts) > 3 || !batchKey.MatchString(q.Key) || !protocol.UUID.MatchString(q.Target) || q.Rights != "" || q.Model != "" && !protocol.ModelID.MatchString(q.Model) {
		return "", errors.New("expected a key, reference chat and two or three task-edit parts")
	}
	if q.Parent != "" && q.Approval != "" {
		return "", errors.New("the active parent supplies the task, omit approval")
	}
	action := q.Action
	if q.Parent != "" {
		action = "preflight"
	} // Inherited tasks carry no user input.
	var roots []string
	for _, part := range q.Parts {
		if part.Title == "" || protocol.CleanTitle(part.Title) != part.Title || utf8.RuneCountInString(part.Title) > 100 {
			return "", errors.New("invalid helper title")
		}
		if _, err := validateGrant(protocol.Request{Action: action, Rights: protocol.TaskEdit, Scope: part.Scope, Text: part.Task, Approval: q.Approval}); err != nil {
			return "", err
		}
		roots = append(roots, part.Scope)
	}
	if err := validateTaskPaths(strings.Join(roots, ","), nil); err != nil {
		return "", err
	}
	data, err := json.Marshal([]any{q.Parent, q.Target, q.Model, q.Parts})
	if err != nil {
		return "", err
	}
	return protocol.Fingerprint(string(data)), nil
}

func batchParent(tx interface{ QueryRow(string, ...any) *sql.Row }, q protocol.Request) error {
	var helper, created, active bool
	if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM batch_children c JOIN creations a ON a.id=c.creation WHERE a.child=?),
 EXISTS(SELECT 1 FROM creations WHERE child=?),
 EXISTS(SELECT 1 FROM grants g JOIN messages m ON m.id=g.id WHERE m.dest=? AND g.state='active')`, q.Chat, q.Chat, q.Chat).Scan(&helper, &created, &active); err != nil {
		return err
	}
	if helper {
		return errors.New("helpers cannot create helpers")
	}
	if q.Parent == "" {
		if active || created {
			return errors.New("expected an active parent task-edit")
		}
		return nil
	}
	var scope string
	if tx.QueryRow(`SELECT scope FROM grants g JOIN messages m ON m.id=g.id JOIN directory d ON d.id=m.sender AND d.archived=0
 WHERE g.id=? AND m.dest=? AND g.rights='task-edit' AND g.state='active'`, q.Parent, q.Chat).Scan(&scope) != nil {
		return errors.New("no active parent owned by this chat")
	}
	roots := strings.Split(scope, ",")
	for _, part := range q.Parts {
		for _, root := range strings.Split(part.Scope, ",") {
			if !slices.Contains(roots, root) {
				return errors.New("helper scope outside parent")
			}
		}
	}
	return nil
}

// Reserve every slot, the key and the single edit approval together. Only
// calls within this reservation bypass the sender's 30-second cooldown.
func reserveBatch(db *sql.DB, q protocol.Request, plan string, proof protocol.View) (string, error) {
	tx, err := db.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var previous string
	err = tx.QueryRow("SELECT plan FROM batches WHERE owner=? AND request_key=?", q.Chat, q.Key).Scan(&previous)
	if err == nil {
		if previous != plan {
			return "", errors.New("key bound to another plan")
		}
		return "", nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if err = batchParent(tx, q); err != nil {
		return "", err
	}
	now := time.Now().Unix()
	// For an inherited split the unique batches.parent is the one-shot
	// reservation. No new user instruction or additional right is consumed.
	if q.Parent == "" {
		if !validProof(q, proof, now) || !protocol.AllowsSplit(q.Approval, len(q.Parts)) {
			return "", protocol.ErrNoApproval
		}
		if err = reserveRight(tx, q.Chat, proof.Instruction, "edit", nil); err != nil {
			return "", err
		}
	}
	var allowed bool
	if err = tx.QueryRow(`SELECT count(*)+?<=5 AND count(*) FILTER(WHERE sender=? AND created>?)=0 FROM creations WHERE created>?`, len(q.Parts), q.Chat, now-30, now-600).Scan(&allowed); err != nil {
		return "", err
	}
	if !allowed {
		return "", errors.New("creation rate limit")
	}
	id := "batch-" + rand.Text()[:16]
	if _, err = tx.Exec("INSERT INTO batches(id,owner,request_key,plan,parent) VALUES(?,?,?,?,nullif(?,''))", id, q.Chat, q.Key, plan, q.Parent); err != nil {
		return "", err
	}
	for i, part := range q.Parts {
		if _, err = tx.Exec("INSERT INTO creations(sender,created) VALUES(?,?)", q.Chat, now); err != nil {
			return "", err
		}
		if _, err = tx.Exec("INSERT INTO batch_children(batch,slot,creation,scope,state) VALUES(?,?,last_insert_rowid(),?,'reserved')", id, i+1, part.Scope); err != nil {
			return "", err
		}
	}
	return id, tx.Commit()
}

func (p *pending) createBatch(db *sql.DB, agent string, q protocol.Request) (r protocol.Response, err error) {
	plan, err := batchPlan(q)
	if err != nil {
		return r, err
	}
	var source, remote, project, existing string
	err = db.QueryRow(`SELECT s.project,d.agent,d.project,coalesce(b.plan,'') FROM directory s JOIN directory d ON d.id=?
 LEFT JOIN batches b ON b.owner=s.id AND b.request_key=? WHERE s.id=? AND s.agent=? AND s.archived=0 AND d.archived=0`, q.Target, q.Key, q.Chat, agent).Scan(&source, &remote, &project, &existing)
	if err != nil {
		return r, errors.New("expected active source and reference chats")
	}
	status := protocol.Request{Action: "batch", Chat: q.Chat, Key: q.Key}
	if existing != "" {
		if existing != plan {
			return r, errors.New("key bound to another plan")
		}
		return handle(db, agent, status, time.Now().Unix())
	}
	if err = batchParent(db, q); err != nil {
		return r, err
	}
	q.Paths = nil
	q.Project = project
	q.Rights = protocol.TaskEdit
	for _, part := range q.Parts {
		q.Scope = part.Scope
		if _, err = p.preflight(remote, project, q); err != nil {
			return r, err
		}
	}
	if err = p.checkModel(remote, &q); err != nil {
		return r, err
	}
	var proof protocol.View
	if q.Parent == "" {
		proof, err = p.ask(agent, protocol.Request{Action: "verify", Project: source, Chat: q.Chat, Target: q.Chat, Rights: protocol.TaskEdit, Split: len(q.Parts), Approval: q.Approval})
		if err != nil {
			return r, err
		}
		if proof.Question != "" {
			q.Approval = "Вопрос агента: " + proof.Question + "\nОтвет пользователя: " + q.Approval
		}
	}
	id, err := reserveBatch(db, q, plan, proof)
	if err != nil {
		return r, err
	}
	if id != "" {
		if q.Parent != "" {
			proof.At = time.Now().Unix() // Start the acceptance window for the whole batch.
		}
		for i, part := range q.Parts {
			q.Scope, q.Text, q.Title = part.Scope, part.Task, part.Title
			if err = p.startHelper(db, agent, remote, q, proof, id, i+1); err != nil {
				return r, err
			}
		}
	}
	return handle(db, agent, status, time.Now().Unix())
}

// A helper needs the same live parent at launch, claim and every check.
const liveBatch = `b.cancelled=0 AND (b.parent IS NULL OR EXISTS(
 SELECT 1 FROM grants p JOIN messages m ON m.id=p.id JOIN directory d ON d.id=m.sender
 WHERE p.id=b.parent AND p.state='active' AND d.archived=0))`

func (p *pending) startHelper(db *sql.DB, agent, remote string, q protocol.Request, proof protocol.View, id string, slot int) error {
	var creation, last int64
	var state string
	err := db.QueryRow(`UPDATE batch_children SET state=CASE WHEN EXISTS(
 SELECT 1 FROM batches b WHERE b.id=batch AND `+liveBatch+`) THEN 'launching' ELSE 'skipped' END
 WHERE batch=? AND slot=? AND state='reserved'
 RETURNING state,creation,(SELECT coalesce(max(rowid),0) FROM chats)`, id, slot).Scan(&state, &creation, &last)
	if errors.Is(err, sql.ErrNoRows) || err == nil && state == "skipped" {
		return nil
	}
	if err != nil {
		return err
	}
	v, err := p.startChat(db, agent, remote, q, true)
	if err == nil {
		err = bindHelper(db, agent, remote, q, proof, id, slot, creation, last, v)
	}
	if err != nil {
		// The remote service may have created a chat. Preserve the slot even
		// if its UUID was lost. No grant exists unless bindHelper committed.
		if v.ID != "" {
			// Remember a known, new UUID even when the grant could not be
			// queued. It is still a child and cannot create other chats.
			if _, err = db.Exec(`UPDATE OR IGNORE creations SET child=? WHERE id=? AND child IS NULL
 AND NOT EXISTS(SELECT 1 FROM chats WHERE id=? AND rowid<=?)`, v.ID, creation, v.ID, last); err != nil {
				return err
			}
		}
		_, err = db.Exec(`UPDATE batch_children SET state=CASE WHEN EXISTS(
 SELECT 1 FROM creations WHERE id=creation AND child IS NOT NULL) THEN 'unassigned' ELSE 'unknown' END
 WHERE batch=? AND slot=? AND state='launching'`, id, slot)
	}
	return err
}

func bindHelper(db *sql.DB, agent, remote string, q protocol.Request, proof protocol.View, id string, slot int, creation, last int64, v protocol.View) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var cancelled bool
	if err = tx.QueryRow("SELECT cancelled FROM batches WHERE id=?", id).Scan(&cancelled); err != nil {
		return err
	}
	if cancelled {
		return errors.New("batch cancelled during launch")
	}
	if err = batchParent(tx, q); err != nil {
		return err
	}
	if q.Parent != "" {
		// Use the immutable assignment, never a forwarded or expired user
		// approval. Bind it in the same transaction that rechecks the parent.
		var task string
		if err = tx.QueryRow("SELECT task FROM grants WHERE id=?", q.Parent).Scan(&task); err != nil {
			return err
		}
		q.Approval = "Часть активного task-edit " + q.Parent + ". Исходная задача: " + task
	}
	v, err = bindChat(tx, agent, remote, q, &proof, creation, last, v)
	if err != nil {
		return err
	}
	res, err := tx.Exec("UPDATE batch_children SET state='retired',grant_id=? WHERE batch=? AND slot=? AND state='launching'", v.GrantID, id, slot)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return errors.New("lost launch reservation")
	}
	return tx.Commit()
}

// Closing a parent and revoking all grants in its batch share one transaction.
func cancelBatch(tx *sql.Tx, id string) error {
	for _, stmt := range []string{
		"UPDATE batches SET cancelled=1 WHERE id=?",
		"UPDATE batch_children SET state='cancelled' WHERE batch=? AND state IN ('reserved','launching')",
		"UPDATE grants SET state='cancelled' WHERE state IN ('pending','active') AND id IN (SELECT grant_id FROM batch_children WHERE batch=?)",
		"UPDATE messages SET state='expired' WHERE state IN ('queued','leased') AND id IN (SELECT grant_id FROM batch_children WHERE batch=?)",
	} {
		if _, err := tx.Exec(stmt, id); err != nil {
			return err
		}
	}
	return nil
}

func taskGuard(tx *sql.Tx, q protocol.Request, g *protocol.Grant, now int64) error {
	var allowed bool
	err := tx.QueryRow(`SELECT b.id,coalesce(b.parent,''),`+liveBatch+`
 FROM batches b JOIN batch_children c ON c.batch=b.id WHERE c.grant_id=?`, g.ID).Scan(&g.BatchID, &g.ParentID, &allowed)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if g.BatchID != "" && (q.Action == "claim" || q.Action == "check") && !allowed {
		return errors.New("parent or batch inactive")
	}
	if q.Action != "check" && q.Action != "finish" && q.Action != "cancel" {
		return nil
	}
	var id string
	if err = tx.QueryRow("SELECT id FROM batches WHERE parent=?", g.ID).Scan(&id); errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if q.Action == "cancel" {
		return cancelBatch(tx, id)
	}
	rows, err := tx.Query(`SELECT c.scope FROM batch_children c LEFT JOIN grants g ON g.id=c.grant_id
 WHERE c.batch=? AND (c.state IN ('reserved','launching') OR g.state='active' OR (g.state='pending' AND g.expires>?))`, id, now)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var scope string
		if err = rows.Scan(&scope); err != nil {
			return err
		}
		if q.Action == "finish" {
			return errors.New("finish or cancel helpers before parent")
		}
		for _, path := range q.Paths {
			for _, root := range strings.Split(scope, ",") {
				if strings.HasPrefix(path, root+"/") {
					return errors.New("root assigned to helper")
				}
			}
		}
	}
	return rows.Err()
}
