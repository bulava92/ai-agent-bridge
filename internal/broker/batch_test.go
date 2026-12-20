package broker

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mandarin/internal/protocol"
)

const (
	batchOwner = "aaaa0000-0000-0000-0000-000000000001"
	batchPeer  = "aaaa0000-0000-0000-0000-000000000002"
	batchBoss  = "aaaa0000-0000-0000-0000-000000000003"
)

type batchFixture struct {
	t            *testing.T
	db           *sql.DB
	path, remote string
	p            *pending
	q            protocol.Request
	proof        protocol.View
}

func newBatch(t *testing.T, remote string, parent bool) *batchFixture {
	t.Helper()
	t.Setenv("MANDARIN_WORKSPACE", "/srv/projects")
	f := &batchFixture{t: t, remote: remote, path: filepath.Join(t.TempDir(), "batch.sqlite"), p: &pending{tasks: map[string]*task{}}}
	var err error
	f.db, err = openDB(f.path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.db.Close() })
	for id, agent := range map[string]string{batchOwner: protocol.Codex, batchPeer: remote, batchBoss: protocol.DeepSeek} {
		f.run(agent, protocol.Request{Action: "register", Chat: id, Project: agent})
	}
	f.q = protocol.Request{Action: "create-task", Chat: batchOwner, Target: batchPeer, Key: "audit", Model: "example", Approval: "Создай два дополнительных чата для исправления A и B", Parts: []protocol.TaskPart{
		{Title: "first", Scope: "/srv/projects/a", Task: "fix A"},
		{Title: "second", Scope: "/srv/projects/b", Task: "fix B"},
	}}
	now := time.Now().Unix()
	f.proof = protocol.View{ID: batchOwner, At: now, Instruction: "split"}
	if parent {
		task := protocol.Request{Chat: batchBoss, Target: batchOwner, Scope: "/srv/projects/a,/srv/projects/b,/srv/projects/c", Text: "fix A B C", Approval: "fix A B C", Rights: protocol.TaskEdit}
		r, e := issue(f.db, protocol.DeepSeek, task, []string{protocol.TaskEdit}, protocol.View{ID: batchBoss, Instruction: "parent", At: now}, now)
		if e != nil {
			t.Fatal(e)
		}
		f.q.Parent = r.Message.ID
		f.q.Approval = ""
		f.claim(protocol.Codex, batchOwner, f.q.Parent)
	}
	return f
}
func (f *batchFixture) run(a string, q protocol.Request) protocol.Response {
	f.t.Helper()
	r, e := handle(f.db, a, q, time.Now().Unix())
	if e != nil {
		f.t.Fatal(q.Action, e)
	}
	return r
}
func (f *batchFixture) deny(a string, q protocol.Request) {
	f.t.Helper()
	if _, e := handle(f.db, a, q, time.Now().Unix()); e == nil {
		f.t.Fatal("unexpected permission", q)
	}
}
func (f *batchFixture) claim(a, id, grant string) *protocol.Grant {
	f.t.Helper()
	m := f.run(a, protocol.Request{Action: "take", Project: a}).Message
	if m.ID != grant || m.To != id {
		f.t.Fatal("wrong delivery", m)
	}
	f.run(a, protocol.Request{Action: "ack", Target: grant})
	g := f.run(a, protocol.Request{Action: "grant", Chat: id, Target: grant}).Grant
	if g.Rights != protocol.TaskEdit || g.State != "pending" {
		f.t.Fatal(g)
	}
	return f.run(a, protocol.Request{Action: "claim", Chat: id, Target: grant, Rights: g.Rights, Scope: g.Scope, Text: g.Task}).Grant
}
func (f *batchFixture) start(before func(int), fail int) *protocol.Batch {
	f.t.Helper()
	done := make(chan struct{})
	var r protocol.Response
	var err error
	go func() { defer close(done); r, err = f.p.createBatch(f.db, protocol.Codex, f.q) }()
	launches := 0
	timeout := time.After(4 * time.Second)
	for {
		select {
		case <-done:
			if err != nil || r.Batch == nil {
				f.t.Fatal(err)
			}
			return r.Batch
		case <-timeout:
			f.t.Fatal("stalled launch")
		case <-time.After(time.Millisecond):
		}
		for _, agent := range []string{protocol.Codex, f.remote} {
			j := f.p.poll(agent, agent)
			if j == nil {
				continue
			}
			var v protocol.View
			if j.Action != "verify" && (j.Approval != "" || j.Text != "") {
				f.t.Fatal("early disclosure")
			}
			switch j.Action {
			case "preflight":
				v.ID = batchPeer
			case "verify":
				if f.q.Parent != "" {
					f.t.Fatal("active parent must not ask for a second user instruction")
				}
				if j.Chat != batchOwner || j.Approval != f.q.Approval || j.Split != len(f.q.Parts) {
					f.t.Fatal("wrong verifier", j)
				}
				v = f.proof
			case "check-model":
				v.Model = j.Model
			case "prepare-review":
				launches++
				if j.Model != f.q.Model || j.Title != f.q.Parts[launches-1].Title {
					f.t.Fatal(j)
				}
				if before != nil {
					before(launches)
				}
				v.ID = fmt.Sprintf("bbbb0000-0000-0000-0000-%012d", launches)
				if fail == launches {
					v = protocol.View{Error: "adapter timeout"}
				}
			default:
				f.t.Fatal("unexpected job", j)
			}
			if e := f.p.complete(agent, protocol.Request{Project: agent, Key: j.Key, View: &v}); e != nil {
				f.t.Fatal(e)
			}
		}
	}
}
func (f *batchFixture) parentCheck(file string) protocol.Request {
	return protocol.Request{Action: "check", Chat: batchOwner, Target: f.q.Parent, Rights: protocol.TaskEdit, Scope: "/srv/projects/a,/srv/projects/b,/srv/projects/c", Paths: []string{"/srv/projects/" + file}}
}
func TestBatchCoordinator(t *testing.T) {
	for _, remote := range []string{protocol.Codex, protocol.Antigravity, protocol.DeepSeek} {
		t.Run(remote, func(t *testing.T) {
			f := newBatch(t, remote, false)
			f.q.Parts = append(f.q.Parts, protocol.TaskPart{Title: "third", Scope: "/srv/projects/c", Task: "fix C"})
			f.q.Approval = "Create 3 chats for A, B and C"
			b := f.start(nil, 2)
			if len(b.Children) != 3 || b.Children[0].State != "pending" || b.Children[1].State != "unknown" || b.Children[2].State != "pending" {
				t.Fatal(b)
			}
			if r, e := f.p.createBatch(f.db, protocol.Codex, f.q); e != nil || r.Batch.ID != b.ID {
				t.Fatal("replay", e)
			}
			q := f.q
			q.Model = "other"
			if _, e := f.p.createBatch(f.db, protocol.Codex, q); e == nil {
				t.Fatal("key reused")
			}
			q = f.q
			q.Key = "other"
			if _, e := reserveBatch(f.db, q, "plan", f.proof); e == nil || !strings.Contains(e.Error(), "already issued") {
				t.Fatal("double spend", e)
			}
			g := f.claim(remote, b.Children[0].Chat, b.Children[0].Grant)
			if !g.Accepted || g.BatchID != b.ID || g.Approval != f.q.Approval {
				t.Fatal(g)
			}
			q.Chat = g.To
			q.Parent = g.ID
			if e := batchParent(f.db, q); e == nil {
				t.Fatal("grandchild allowed")
			}
			if _, e := f.p.delegate(f.db, remote, protocol.Request{Chat: g.To, Action: "delegate"}); e == nil {
				t.Fatal("redelegation")
			}
			cancel := protocol.Request{Action: "cancel", Target: b.ID, Chat: batchBoss}
			f.deny(protocol.DeepSeek, cancel)
			cancel.Chat = batchOwner
			b = f.run(protocol.Codex, cancel).Batch
			if !b.Cancelled || b.Children[0].State != "cancelled" || b.Children[2].State != "cancelled" {
				t.Fatal(b)
			}
			if f.run(remote, protocol.Request{Action: "take", Project: remote}).Message.ID != "" {
				t.Fatal("delivery after cancel")
			}
		})
	}
}
func TestParentBatch(t *testing.T) {
	f := newBatch(t, protocol.Antigravity, true)
	finish := protocol.Request{Action: "finish", Chat: batchOwner, Target: f.q.Parent}
	b := f.start(func(slot int) {
		f.deny(protocol.Codex, finish)
		f.deny(protocol.Codex, f.parentCheck("b/x"))
	}, 0)
	f.run(protocol.Codex, f.parentCheck("c/y"))
	for _, child := range b.Children {
		g := f.claim(f.remote, child.Chat, child.Grant)
		if !g.Accepted || g.ParentID != f.q.Parent {
			t.Fatal(g)
		}
		check := protocol.Request{Action: "check", Chat: g.To, Target: g.ID, Scope: g.Scope, Rights: g.Rights, Paths: []string{g.Scope + "/x", g.Scope + "/y"}}
		if !f.run(f.remote, check).Grant.Allowed {
			t.Fatal("batch check failed")
		}
		check.Paths = []string{"/srv/projects/c/x"}
		f.deny(f.remote, check)
		f.deny(protocol.Codex, finish)
		f.run(f.remote, protocol.Request{Action: "finish", Chat: g.To, Target: g.ID})
	}
	f.run(protocol.Codex, f.parentCheck("b/x"))
	f.run(protocol.Codex, finish)
}
func TestBatchCancelDuringLaunch(t *testing.T) {
	f := newBatch(t, protocol.DeepSeek, true)
	b := f.start(func(slot int) {
		if slot == 2 {
			c := f.run(protocol.Codex, protocol.Request{Action: "batch", Chat: batchOwner, Key: f.q.Key}).Batch.Children[0]
			g := f.claim(f.remote, c.Chat, c.Grant)
			f.run(protocol.DeepSeek, protocol.Request{Action: "cancel", Chat: batchBoss, Target: f.q.Parent})
			f.deny(f.remote, protocol.Request{Action: "check", Chat: g.To, Target: g.ID, Scope: g.Scope, Rights: g.Rights, Paths: []string{g.Scope + "/x"}})
		}
	}, 0)
	if !b.Cancelled || b.Children[0].State != "cancelled" || b.Children[1].Grant != "" || b.Children[1].Chat == "" {
		t.Fatal("late child gained rights", b)
	}
}
func TestBatchValidation(t *testing.T) {
	f := newBatch(t, protocol.Antigravity, true)
	for _, scope := range []string{"/srv/projects/a", "/srv/projects/a/sub", "/srv/projects/.git", "/srv/projects/outside", "/srv/projects/b,/srv/projects/other"} {
		q := f.q
		q.Parts = append([]protocol.TaskPart{}, q.Parts...)
		q.Parts[1].Scope = scope
		if _, err := batchPlan(q); err == nil && batchParent(f.db, q) == nil {
			t.Fatal("unsafe scope", scope)
		}
	}
	q := f.q
	q.Parts = append([]protocol.TaskPart{}, q.Parts...)
	q.Parts[0].Scope = "/srv/projects/production"
	if _, err := batchPlan(q); err == nil {
		t.Fatal("protected root accepted without parent")
	}
	q = f.q
	q.Parent = ""
	if batchParent(f.db, q) == nil {
		t.Fatal("omitted parent")
	}
	q = f.q
	q.Approval = "create 3 chats"
	if _, err := batchPlan(q); err == nil {
		t.Fatal("caller supplied parent approval")
	}
	coordinator := newBatch(t, protocol.DeepSeek, false)
	coordinator.q.Approval = q.Approval
	if _, err := reserveBatch(coordinator.db, coordinator.q, "plan", coordinator.proof); err == nil {
		t.Fatal("wrong count")
	}
	q = f.q
	q.Rights = "sudo"
	if _, err := batchPlan(q); err == nil {
		t.Fatal("extra right")
	}
}

func TestBatchRestart(t *testing.T) {
	f := newBatch(t, protocol.Antigravity, true)
	plan, err := batchPlan(f.q)
	if err != nil {
		t.Fatal(err)
	}
	id, e := reserveBatch(f.db, f.q, plan, f.proof)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = f.db.Exec("UPDATE batch_children SET state='launching' WHERE slot=1"); e != nil {
		t.Fatal(e)
	}
	f.db.Close()
	f.db, e = openDB(f.path)
	if e != nil {
		t.Fatal(e)
	}
	r, e := f.p.createBatch(f.db, protocol.Codex, f.q)
	if e != nil || r.Batch.ID != id || r.Batch.Children[0].State != "unknown" || r.Batch.Children[1].State != "skipped" {
		t.Fatal("replay after restart", r.Batch, e)
	}
	f.run(protocol.Codex, f.parentCheck("a/file"))
	f.deny(protocol.DeepSeek, protocol.Request{Action: "batch", Chat: batchBoss, Key: f.q.Key})
}

func TestBatchParentCancelPending(t *testing.T) {
	f := newBatch(t, protocol.DeepSeek, true)
	b := f.start(nil, 0)
	g := f.claim(f.remote, b.Children[0].Chat, b.Children[0].Grant)
	second := f.run(f.remote, protocol.Request{Action: "take", Project: f.remote}).Message
	if second.ID != b.Children[1].Grant {
		t.Fatal(second)
	}
	f.run(protocol.DeepSeek, protocol.Request{Action: "cancel", Chat: batchBoss, Target: f.q.Parent})
	f.deny(f.remote, protocol.Request{Action: "check", Chat: g.To, Target: g.ID, Scope: g.Scope, Rights: g.Rights, Paths: []string{g.Scope + "/file"}})
	f.deny(f.remote, protocol.Request{Action: "claim", Chat: second.To, Target: second.ID, Scope: f.q.Parts[1].Scope, Rights: protocol.TaskEdit, Text: f.q.Parts[1].Task})
	f.deny(f.remote, protocol.Request{Action: "ack", Target: second.ID})
}

func TestBatchBindingFailure(t *testing.T) {
	f := newBatch(t, protocol.Codex, false)
	if _, err := f.db.Exec("CREATE TRIGGER refuse BEFORE INSERT ON grants BEGIN SELECT RAISE(ABORT,'busy'); END;"); err != nil {
		t.Fatal(err)
	}
	b := f.start(nil, 0)
	for _, c := range b.Children {
		if c.State != "unassigned" || c.Chat == "" || c.Grant != "" {
			t.Fatal(c)
		}
		if batchParent(f.db, protocol.Request{Chat: c.Chat}) == nil {
			t.Fatal("unassigned helper created children")
		}
	}
}

func TestBatchArchiveDuringLaunch(t *testing.T) {
	f := newBatch(t, protocol.Antigravity, true)
	b := f.start(func(slot int) {
		if slot != 1 {
			t.Fatal("started after archive")
		}
		f.run(protocol.DeepSeek, protocol.Request{Action: "archive", Chat: batchBoss, Target: batchBoss})
	}, 0)
	if b.Children[0].State != "unassigned" || b.Children[1].State != "skipped" {
		t.Fatal(b)
	}
	f.run(protocol.DeepSeek, protocol.Request{Action: "restore", Chat: batchBoss, Target: batchBoss})
	f.run(protocol.Codex, f.parentCheck("b/file"))
}

func TestBatchLocalReply(t *testing.T) {
	f := newBatch(t, protocol.Codex, false)
	b := f.start(nil, 2)
	g := f.claim(protocol.Codex, b.Children[0].Chat, b.Children[0].Grant)
	f.deny(protocol.Codex, protocol.Request{Action: "send", Chat: g.To, Target: g.From, Text: "direct"})
	question := protocol.Request{Action: "reply", Chat: g.To, Target: g.ID, Text: "which file?"}
	msg := f.run(protocol.Codex, question).Message
	if m := f.run(protocol.Codex, protocol.Request{Action: "take", Project: protocol.Codex}).Message; m.ID != msg.ID || m.To != g.From {
		t.Fatal("wrong recipient", m)
	}
	answer := protocol.Request{Action: "reply", Chat: g.From, Target: msg.ID, Text: "list.go"}
	if f.run(protocol.Codex, answer).Message.To != g.To {
		t.Fatal("wrong thread")
	}
	f.run(protocol.Codex, protocol.Request{Action: "cancel", Chat: g.From, Target: b.ID})
	f.deny(protocol.Codex, question)
	f.deny(protocol.Codex, answer)
}

func TestInheritedBatch(t *testing.T) {
	f := newBatch(t, protocol.DeepSeek, true)
	if _, err := f.db.Exec("UPDATE grants SET approval='',expires=1 WHERE id=?", f.q.Parent); err != nil {
		t.Fatal(err)
	}
	f.proof = protocol.View{}
	b := f.start(nil, 0)
	status := protocol.Request{Action: "batch", Chat: batchBoss, Parent: f.q.Parent}
	observed := f.run(protocol.DeepSeek, status).Batch
	if observed.ID != b.ID || observed.Cancelled || observed.Parent != f.q.Parent {
		t.Fatal(observed)
	}
	for i, c := range b.Children {
		g := f.claim(f.remote, c.Chat, c.Grant)
		if g.Scope != f.q.Parts[i].Scope || g.ParentID != f.q.Parent || !strings.Contains(g.Approval, "fix A B C") || !strings.Contains(g.Approval, f.q.Parent) {
			t.Fatal(g)
		}
		local := status
		local.Chat = c.Chat
		f.deny(f.remote, local)
	}
	f.run(protocol.DeepSeek, protocol.Request{Action: "cancel", Chat: batchBoss, Target: f.q.Parent})
	observed = f.run(protocol.DeepSeek, status).Batch
	if !observed.Cancelled || len(observed.Children) != 2 {
		t.Fatal(observed)
	}
	for _, c := range observed.Children {
		if c.State != "cancelled" {
			t.Fatal(c)
		}
	}
	q := f.q
	q.Key = "more"
	if _, err := f.p.createBatch(f.db, protocol.Codex, q); err == nil {
		t.Fatal("revoked parent reused")
	}
}

func TestCoordinatorAssignment(t *testing.T) {
	f := newBatch(t, protocol.Codex, false)
	f.q.Approval = "Please fix A and B in their respective repositories."
	if b := f.start(nil, 0); len(b.Children) != 2 {
		t.Fatal(b)
	}
}
