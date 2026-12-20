package broker

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mandarin/internal/protocol"
)

func TestOneShot(t *testing.T) {
	platformPairs(t, func(t *testing.T, agent, peer string) {
		path := filepath.Join(t.TempDir(), "grant.sqlite")
		db, e := openDB(path)
		if e != nil {
			t.Fatal(e)
		}
		defer func() { db.Close() }()
		const third = "33333333-3333-4333-8333-333333333333"
		for id, user := range map[string]string{ownerID: agent, targetID: peer, third: peer} {
			if _, e = handle(db, user, protocol.Request{Action: "register", Chat: id, Project: user}, 1); e != nil {
				t.Fatal(e)
			}
		}
		q := protocol.Request{Action: "delegate", Chat: ownerID, Target: targetID, Scope: "/srv/projects/example", Text: "sudo example", Approval: "Разрешаю один раз «sudo example»", Rights: "sudo"}
		rights, e := validateGrant(q)
		if e != nil {
			t.Fatal(e)
		}
		proof := protocol.View{ID: ownerID, Instruction: "turn", At: 100}
		makeGrant := func(ref string) string {
			t.Helper()
			proof.Instruction = ref
			r, err := issue(db, agent, q, rights, proof, 101)
			if err != nil {
				t.Fatal(err)
			}
			return r.Message.ID
		}
		id := makeGrant("first")
		claim := protocol.Request{Action: "claim", Chat: targetID, Target: id, Scope: q.Scope, Text: q.Text, Rights: q.Rights}
		deny := func(who string, x protocol.Request) {
			t.Helper()
			if _, err := handle(db, who, x, 102); err == nil {
				t.Fatal("unexpected success", x.Action)
			}
		}
		deny(peer, claim)
		m, err := handle(db, peer, protocol.Request{Action: "take", Project: peer}, 102)
		if err != nil || m.Message.ID != id {
			t.Fatal("delivery", err)
		}
		in, err := handle(db, peer, protocol.Request{Action: "inbox", Chat: targetID}, 102)
		if err != nil || len(in.Inbox) != 1 || in.Inbox[0].Kind != "grant" || in.Inbox[0].ID != id ||
			in.Inbox[0].Label != m.Message.Label || m.Message.Text != "Поручение на одну попытку. "+q.Text {
			t.Fatal("missing grant metadata or incorrect visible text", err)
		}
		deny(agent, claim)
		deny(peer, protocol.Request{Action: "grant", Chat: third, Target: id})
		deny(peer, protocol.Request{Action: "cancel", Chat: targetID, Target: id})
		for _, f := range []func(*protocol.Request){
			func(x *protocol.Request) { x.Chat = third }, func(x *protocol.Request) { x.Scope += "/other" },
			func(x *protocol.Request) { x.Rights = "prod" }, func(x *protocol.Request) { x.Text += " extra" },
		} {
			wrong := claim
			f(&wrong)
			deny(peer, wrong)
		}
		check := func() protocol.Grant {
			t.Helper()
			r, e := handle(db, peer, protocol.Request{Action: "grant", Chat: targetID, Target: id}, 103)
			if e != nil || r.Grant.Accepted {
				t.Fatal("inspection must not authorize", e)
			}
			return *r.Grant
		}
		if check().State != "pending" {
			t.Fatal("missing pending grant")
		}
		done := make(chan bool, 2)
		for range 2 {
			go func() { r, e := handle(db, peer, claim, 104); done <- e == nil && r.Grant.Accepted }()
		}
		if <-done == <-done {
			t.Fatal("expected one winner")
		}
		if e = db.Close(); e != nil {
			t.Fatal(e)
		}
		db, e = openDB(path)
		if e != nil {
			t.Fatal(e)
		}
		if check().State != "claimed" {
			t.Fatal("lost spent marker")
		}
		deny(peer, claim)
		another := q
		another.Target = third
		if _, e = issue(db, agent, another, rights, proof, 105); e == nil {
			t.Fatal("reissued to another chat")
		}
		id = makeGrant("second")
		claim.Target = id
		if _, e = handle(db, agent, protocol.Request{Action: "cancel", Chat: ownerID, Target: id}, 106); e != nil {
			t.Fatal(e)
		}
		deny(peer, claim)
		if check().State != "cancelled" {
			t.Fatal("revocation")
		}
		id = makeGrant("third")
		if r, e := handle(db, peer, protocol.Request{Action: "take", Project: peer}, 107); e != nil || r.Message.ID != id {
			t.Fatal("cancelled grant delivered")
		}
		claim.Target = id
		if _, e = handle(db, peer, claim, 100+grantWindow); e == nil {
			t.Fatal("expired grant")
		}
		if _, e = issue(db, agent, q, rights, protocol.View{ID: ownerID, Instruction: "old", At: 100}, 100+grantWindow); e == nil {
			t.Fatal("stale source")
		}
		plain, e := handle(db, agent, protocol.Request{Action: "send", Chat: ownerID, Target: targetID, Text: m.Message.Text}, 108)
		if e != nil {
			t.Fatal(e)
		}
		deny(peer, protocol.Request{Action: "grant", Chat: targetID, Target: plain.Message.ID})
		if e := expire(db, time.Unix(8*86400, 0)); e != nil {
			t.Fatal(e)
		}
		var n int
		if e := db.QueryRow("SELECT count(*) FROM issued").Scan(&n); e != nil || n != 0 {
			t.Fatal("retention", e)
		}
	})
}

func TestGrantValidation(t *testing.T) {
	q := protocol.Request{Action: "verify", Chat: ownerID, Target: ownerID, Scope: "/srv/projects/example", Text: "проверь", Approval: "прошу проверь", Rights: "review"}
	for _, bad := range []string{"sudo", "prod", "all", "edit,edit", "network", ""} {
		copy := q
		copy.Rights = bad
		if _, err := validateGrant(copy); err == nil {
			t.Fatal("invalid right", bad)
		}
	}
	q.Scope = "/srv/projects/production"
	if _, err := validateGrant(q); err == nil {
		t.Fatal("missing PROD approval")
	}
}

func TestDevGitGrant(t *testing.T) {
	const roots = "/srv/projects/app,/srv/projects/ui"
	q := protocol.Request{
		Action: "delegate", Chat: ownerID, Target: targetID, Scope: roots, Rights: "push,commit,gitea,test,build",
		Text:     "Тематические коммиты; тесты, сборка, push в origin и закрытие app#1, ui#2",
		Approval: "Поручи прогнать тесты, собрать, закоммитить по темам, запушить оба репозитория и закрыть задачи",
	}
	rights, err := validateGrant(q)
	if err != nil {
		t.Fatal(err)
	}
	pre := q
	pre.Approval = ""
	if _, err := validateGrant(pre); err != protocol.ErrNoApproval {
		t.Fatal("missing approval", err)
	}
	pre.Action = "preflight"
	if _, err := validateGrant(pre); err != nil {
		t.Fatal(err)
	}
	for _, right := range []string{"commit", "push", "gitea", "commit,push", "test,build", "test,build,commit,push,gitea"} {
		part := q
		part.Rights = right
		if _, err := validateGrant(part); err != nil {
			t.Fatal(right, err)
		}
	}
	// Many DEV worktrees (> 512 bytes) fit in a single grant without splitting.
	var many []string
	for i := range 20 {
		many = append(many, "/srv/projects/repo-with-long-name-"+string(rune('a'+i))+"-service-module")
	}
	big := q
	big.Rights = protocol.TaskEdit
	big.Scope = strings.Join(many, ",")
	if len(big.Scope) <= 512 {
		t.Fatal("expected scope > 512 bytes")
	}
	if _, err := validateGrant(big); err != nil {
		t.Fatal("large multi-repo scope rejected:", err)
	}
	// Single-path DEV test/build works on subdirectories without verbatim quoting.
	devSub := q
	devSub.Scope = "/srv/projects/app/tests/unit"
	for _, right := range []string{"test", "build", "test,build"} {
		devSub.Rights = right
		if _, err := validateGrant(devSub); err != nil {
			t.Fatal(right, err)
		}
	}
	// PROD test still requires prod right and explicitOperation.
	prodTest := devSub
	prodTest.Scope, prodTest.Rights = "/srv/projects/production", "prod,test"
	if _, err := validateGrant(prodTest); err == nil {
		t.Fatal("prod test accepted without explicit operation")
	}
	for _, scope := range []string{roots + ",/srv/projects/production", roots + ",/tmp/ui", roots + ",/srv/projects/app", "/srv/projects/app/src"} {
		bad := q
		bad.Scope = scope
		if _, err := validateGrant(bad); err == nil {
			t.Fatal(scope)
		}
	}
	for _, extra := range []string{"network", "prod", "sudo", "git-history", "delete", "push", "task-edit"} {
		bad := q
		bad.Scope, bad.Approval, bad.Rights = "/srv/projects/app", q.Text, q.Rights+","+extra
		if _, err := validateGrant(bad); err == nil {
			t.Fatal(extra)
		}
	}
	db, err := openDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	run := func(agent string, req protocol.Request) protocol.Response {
		t.Helper()
		r, err := handle(db, agent, req, 102)
		if err != nil {
			t.Fatal(req.Action, err)
		}
		return r
	}
	run(protocol.Codex, protocol.Request{Action: "register", Chat: ownerID, Project: protocol.Codex})
	run(protocol.DeepSeek, protocol.Request{Action: "register", Chat: targetID, Project: protocol.DeepSeek})
	proof := protocol.View{ID: ownerID, Instruction: "one", At: 100}
	r, err := issue(db, protocol.Codex, q, rights, proof, 102)
	if err != nil {
		t.Fatal(err)
	}
	id := r.Message.ID
	run(protocol.DeepSeek, protocol.Request{Action: "take", Project: protocol.DeepSeek})
	claim := protocol.Request{Action: "claim", Chat: targetID, Target: id, Scope: roots, Rights: "build,commit,gitea,push,test", Text: q.Text}
	if g := run(protocol.DeepSeek, claim).Grant; !g.Accepted || g.State != "claimed" || g.Approval != q.Approval {
		t.Fatal("expected one claim with original approval")
	}
	if _, err := handle(db, protocol.DeepSeek, claim, 102); err == nil {
		t.Fatal("second claim")
	}
	if g := run(protocol.DeepSeek, protocol.Request{Action: "finish", Chat: targetID, Target: id}).Grant; g.State != "completed" {
		t.Fatal("expected completed grant")
	}
	// Multiple DEV grants from the same instruction work within devGrantWindow (e.g. after 2h),
	// but expire after devGrantWindow.
	if _, err := issue(db, protocol.Codex, q, rights, proof, 100+7200); err != nil {
		t.Fatal("second DEV grant from same instruction failed:", err)
	}
	if _, err := issue(db, protocol.Codex, q, rights, proof, 100+devGrantWindow); err == nil {
		t.Fatal("expired DEV instruction accepted")
	}
}

func TestExplicitOperation(t *testing.T) {
	if explicitOperation("разрешаю sudo command --only A", "sudo command") || explicitOperation("разрешаю «sudo»", "sudo") || !explicitOperation("разрешаю «sudo command»", "sudo command") {
		t.Fatal("operation boundary")
	}
}

func TestTaskBoundaries(t *testing.T) {
	const roots = "/srv/projects/app,/srv/projects/ui"
	q := protocol.Request{Rights: protocol.TaskEdit, Scope: roots, Text: "Исправить все три замечания из отчёта v1", Approval: "Да, все три замечания в app и ui на DEV"}
	for _, rights := range []string{"task-edit,edit", "test,task-edit", "task-edit,sudo", "task-edit,prod", "task-edit,push", "task-edit,review"} {
		bad := q
		bad.Rights = rights
		if _, err := validateGrant(bad); err == nil {
			t.Fatal(rights)
		}
	}
	for _, scope := range []string{"/srv/projects", "/home/user", "/srv/projects/production", roots + ",/srv/projects/production", roots + ",/srv/projects/ui", "/srv/projects/app/src", "/srv/projects/app/../ui", "/srv/projects/*"} {
		bad := q
		bad.Scope = scope
		if _, err := validateGrant(bad); err == nil {
			t.Fatal(scope)
		}
	}
	for _, file := range []string{"/srv/projects/app", "/srv/projects/app2/a", "/srv/projects/production/x", "/srv/projects/app/../ui/x", "/srv/projects/ui/.git/config", "/srv/projects/ui/**", "src/file"} {
		if validateTaskPaths(roots, []string{"/srv/projects/app/file", file}) == nil {
			t.Fatal(file)
		}
	}
}

func TestTaskEdit(t *testing.T) {
	platformPairs(t, func(t *testing.T, sender, recipient string) {
		path := filepath.Join(t.TempDir(), "task.sqlite")
		db, err := openDB(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { db.Close() }()
		now := time.Now().Unix()
		run := func(agent string, q protocol.Request) protocol.Response {
			t.Helper()
			r, e := handle(db, agent, q, now)
			if e != nil {
				t.Fatal(q.Action, e)
			}
			return r
		}
		for who, id := range map[string]string{sender: ownerID, recipient: targetID} {
			run(who, protocol.Request{Action: "register", Chat: id, Project: who})
		}
		q := protocol.Request{Chat: ownerID, Target: targetID, Rights: protocol.TaskEdit, Scope: "/srv/projects/app,/srv/projects/ui", Text: "Исправить три замечания из отчёта v1", Approval: "Исправь все три замечания в app и ui"}
		rights, err := validateGrant(q)
		if err != nil {
			t.Fatal(err)
		}
		p := &pending{tasks: make(map[string]*task)}
		for _, end := range []string{"finish", "cancel"} {
			proof := protocol.View{ID: ownerID, Instruction: end, At: now}
			r, e := issue(db, sender, q, rights, proof, now)
			if e != nil {
				t.Fatal(e)
			}
			id := r.Message.ID
			m := run(recipient, protocol.Request{Action: "take", Project: recipient}).Message
			if m.ID != id {
				t.Fatal("task delivery")
			}
			run(recipient, protocol.Request{Action: "ack", Target: id})
			claim := protocol.Request{Action: "claim", Chat: targetID, Target: id, Scope: q.Scope, Rights: q.Rights, Text: q.Text}
			check := protocol.Request{Action: "check", Chat: targetID, Target: id, Paths: []string{"/srv/projects/app/src/a", "/srv/projects/ui/b"}}
			// Simulate a real recipient worker, including cancellation between
			// preflight and the transaction that returns the permission.
			invoke := func(req protocol.Request, cancel bool) *protocol.Grant {
				t.Helper()
				done := make(chan *protocol.Grant, 1)
				go func() { v, _ := p.checkScope(db, recipient, req); done <- v.Grant }()
				var job *protocol.Request
				for until := time.Now().Add(time.Second); job == nil && time.Now().Before(until); {
					job = p.poll(recipient, recipient)
					if job == nil {
						time.Sleep(time.Millisecond)
					}
				}
				if job == nil || job.Scope != q.Scope || job.Rights != q.Rights || len(job.Paths) != len(req.Paths) {
					t.Fatal("scope check not dispatched")
				}
				if cancel {
					run(sender, protocol.Request{Action: "cancel", Chat: ownerID, Target: id})
				}
				if e := p.complete(recipient, protocol.Request{Project: recipient, Key: job.Key, View: &protocol.View{ID: targetID}}); e != nil {
					t.Fatal(e)
				}
				return <-done
			}
			if _, e = p.checkScope(db, recipient, check); e == nil {
				t.Fatal("check before claim")
			}
			if g := invoke(claim, false); g == nil || !g.Accepted || g.State != "active" || g.Allowed {
				t.Fatal("claim", g)
			}
			if _, e = p.checkScope(db, recipient, claim); e == nil {
				t.Fatal("repeated claim")
			}
			if _, e = handle(db, recipient, protocol.Request{Action: "cancel", Chat: targetID, Target: id}, now); e == nil {
				t.Fatal("recipient cancelled")
			}
			if _, e = handle(db, sender, protocol.Request{Action: "finish", Chat: ownerID, Target: id}, now); e == nil {
				t.Fatal("sender finished")
			}
			if _, e = p.checkScope(db, sender, check); e == nil {
				t.Fatal("wrong agent")
			}
			if g := invoke(check, false); g == nil || !g.Allowed || g.Accepted {
				t.Fatal("first batch", g)
			}
			if e = expire(db, time.Unix(now+8*86400, 0)); e != nil {
				t.Fatal(e)
			}
			db.Close()
			db, err = openDB(path)
			if err != nil {
				t.Fatal(err)
			}
			check.Paths = []string{"/srv/projects/ui/next"}
			if g := invoke(check, false); g == nil || !g.Allowed || g.Approval != "" || g.Task != q.Text {
				t.Fatal("lost task or retained approval", g)
			}
			if end == "cancel" {
				if invoke(check, true) != nil {
					t.Fatal("revoked while checking")
				}
			} else if g := run(recipient, protocol.Request{Action: "finish", Chat: targetID, Target: id}).Grant; g.State != "completed" {
				t.Fatal(g)
			}
			if _, e = p.checkScope(db, recipient, check); e == nil {
				t.Fatal("closed task reused")
			}
		}
	})
}

func TestConfiguredPaths(t *testing.T) {
	t.Setenv("MANDARIN_WORKSPACE", "/work")
	t.Setenv("MANDARIN_PROD_ROOT", "/work/live")
	if validateTaskPaths("/work/app", []string{"/work/app/code.go"}) != nil {
		t.Fatal("configured workspace rejected")
	}
	for _, root := range []string{"/work/live", "/srv/projects/app", "/work/app,/work/live"} {
		if validateTaskPaths(root, nil) == nil {
			t.Fatal("unexpected task scope", root)
		}
	}
	q := protocol.Request{Rights: "edit", Scope: "/work/live/app", Text: "edit", Approval: "edit"}
	if _, err := validateGrant(q); err == nil {
		t.Fatal("production subdirectory accepted")
	}
}

func TestLinkedTaskGrant(t *testing.T) {
	ws := t.TempDir()
	t.Setenv("MANDARIN_WORKSPACE", ws)
	t.Setenv("MANDARIN_PROD_ROOT", ws+"/production")
	repo := ws + "/app"
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Env = []string{"HOME=" + ws, "GIT_CONFIG_NOSYSTEM=1", "PATH=" + os.Getenv("PATH")}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %s: %v %s", args[0], err, out)
		}
	}
	git("init", "-q", repo)
	git("-C", repo, "-c", "user.name=Test", "-c", "user.email=test@example.org", "commit", "--allow-empty", "-qm", "fixture")
	a, b := ws+"/trees/app/first", ws+"/trees/app/second"
	git("-C", repo, "worktree", "add", "--detach", a)
	git("-C", repo, "worktree", "add", "--detach", b)
	q := protocol.Request{Rights: protocol.TaskEdit, Text: "Edit the selected trees", Approval: "Edit the selected trees"}
	grant := func(scope string, ok bool) {
		t.Helper()
		q.Scope = scope
		if _, err := validateGrant(q); (err == nil) != ok {
			t.Fatalf("scope %s: %v", scope, err)
		}
	}
	grant(a+","+b, true)
	grant(a, true)
	for _, path := range []string{repo + "/a", b + "/a", a + "/.git/config", a + "/../second/a"} {
		if validateTaskPaths(a, []string{path}) == nil {
			t.Fatal("unexpected file", path)
		}
	}
	if err := validateTaskPaths(a+","+b, []string{a + "/new", b + "/file"}); err != nil {
		t.Fatal(err)
	}
	grant(ws+"/trees/app", false)
	grant(a+","+a, false)
	grant(a+","+ws+"/trees", false)
	grant(repo+"/.git/worktrees/first", false)
	if err := os.Symlink(a, ws+"/trees/alias"); err != nil {
		t.Fatal(err)
	}
	grant(ws+"/trees/alias", false)
	t.Setenv("MANDARIN_PROD_ROOT", repo)
	grant(a, false)
	t.Setenv("MANDARIN_PROD_ROOT", ws+"/production")
	marker, err := os.ReadFile(b + "/.git")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(a+"/.git", marker, 0600); err != nil {
		t.Fatal(err)
	}
	grant(a, false)
}
