package broker

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"mandarin/internal/protocol"
)

func local(agent string) actor {
	return actor{agent: agent, node: protocol.LocalNode()}
}

func TestLegacyNodeMigration(t *testing.T) {
	t.Setenv("MANDARIN_NODE", "hub")
	path := filepath.Join(t.TempDir(), "legacy.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`
 CREATE TABLE chats(id TEXT PRIMARY KEY, agent TEXT NOT NULL, project TEXT NOT NULL, name TEXT NOT NULL, seen INTEGER NOT NULL);
 INSERT INTO chats VALUES('11111111-1111-4111-8111-111111111111', 'codex', '-', 'Legacy', 100);
 CREATE TABLE file_locks(path TEXT PRIMARY KEY, owner TEXT NOT NULL, agent TEXT NOT NULL, note TEXT NOT NULL DEFAULT '', created INTEGER NOT NULL, expires INTEGER NOT NULL);
 INSERT INTO file_locks VALUES('/srv/app/file.go', '11111111-1111-4111-8111-111111111111', 'codex', 'old', 100, 9999999999);`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()

	db, err = openDB(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	r, err := handle(db, actor{protocol.Codex, "hub"}, protocol.Request{Action: "list"}, 200)
	if err != nil || len(r.Chats) != 1 || r.Chats[0].Node != "hub" {
		t.Fatalf("chat migration failed: %+v err=%v", r.Chats, err)
	}
	l, err := handle(db, actor{protocol.Codex, "hub"}, protocol.Request{Action: "locks"}, 200)
	if err != nil || len(l.Locks) != 1 || l.Locks[0].Node != "hub" {
		t.Fatalf("lock migration failed: %+v err=%v", l.Locks, err)
	}
}

func TestResolveCallerEnforcement(t *testing.T) {
	localIdent := protocol.PeerIdentity{Agent: protocol.Codex, Node: "hub", Remote: false}
	who, err := resolveCaller(localIdent, protocol.Request{Action: "send", Agent: protocol.DeepSeek})
	if err != nil || who != (actor{protocol.Codex, "hub"}) {
		t.Fatalf("local identity must ignore request agent: %+v err=%v", who, err)
	}

	remoteIdent := protocol.PeerIdentity{Node: "edge", Remote: true}
	if _, err := resolveCaller(remoteIdent, protocol.Request{Action: "send"}); err == nil {
		t.Fatal("remote mutating request without agent must fail")
	}
	if _, err := resolveCaller(remoteIdent, protocol.Request{Action: "send", Agent: "root"}); err == nil {
		t.Fatal("remote request with invalid agent must fail")
	}
	for _, action := range []string{"serve", "codex-worker", "deepseek-worker"} {
		if _, err := resolveCaller(remoteIdent, protocol.Request{Action: action, Agent: protocol.Codex}); err == nil {
			t.Fatalf("remote command %s must be rejected", action)
		}
	}
	for _, action := range []string{"health", "list", "locks"} {
		who, err = resolveCaller(remoteIdent, protocol.Request{Action: action})
		if err != nil || who != (actor{"", "edge"}) {
			t.Fatalf("remote %s failed: %+v err=%v", action, who, err)
		}
	}
	who, err = resolveCaller(remoteIdent, protocol.Request{Action: "send", Agent: protocol.Antigravity})
	if err != nil || who != (actor{protocol.Antigravity, "edge"}) {
		t.Fatalf("remote agent binding failed: %+v err=%v", who, err)
	}
}

func TestMultiNodeIsolationAndCrossNodeCreate(t *testing.T) {
	t.Setenv("MANDARIN_NODE", "hub")
	t.Setenv("MANDARIN_NODE_LABEL", "Hub")
	t.Setenv("MANDARIN_REMOTE_NODES", "edge:mandarin-edge:Edge")

	db, err := openDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const (
		hubChat   = "11111111-1111-4111-8111-111111111111"
		edgeChat  = "22222222-2222-4222-8222-222222222222"
		childChat = "33333333-3333-4333-8333-333333333333"
	)
	hub := actor{protocol.Antigravity, "hub"}
	edge := actor{protocol.Antigravity, "edge"}
	now := int64(5000)

	if _, err = handle(db, hub, protocol.Request{Action: "register", Chat: hubChat, Project: "p1", Text: "Hub chat"}, now); err != nil {
		t.Fatal(err)
	}
	if _, err = handle(db, edge, protocol.Request{Action: "register", Chat: edgeChat, Project: "p1", Text: "Edge chat"}, now); err != nil {
		t.Fatal(err)
	}
	// Same agent on another node cannot hijack registration or archive.
	if _, err = handle(db, edge, protocol.Request{Action: "register", Chat: hubChat, Project: "p1"}, now); err == nil {
		t.Fatal("edge hijacked hub chat")
	}
	if _, err = handle(db, edge, protocol.Request{Action: "archive", Chat: edgeChat, Target: hubChat}, now); err != nil {
		t.Fatalf("cross-node archive failed: %v", err)
	}
	if _, err = handle(db, edge, protocol.Request{Action: "restore", Chat: edgeChat, Target: hubChat}, now); err != nil {
		t.Fatalf("cross-node restore failed: %v", err)
	}

	// Message delivery, titles, ack and labels stay isolated across nodes sharing agent+project.
	if _, err = handle(db, hub, protocol.Request{Action: "register", Chat: childChat, Project: "p1"}, now); err != nil {
		t.Fatal(err)
	}
	if _, e := handle(db, hub, protocol.Request{Action: "send", Chat: hubChat, Target: childChat, Text: "local"}, now); e == nil {
		t.Fatal("expected same-node Antigravity send to be rejected")
	}
	if _, err = db.Exec("DELETE FROM messages WHERE dest=?; DELETE FROM chats WHERE id=?", childChat, childChat); err != nil {
		t.Fatal(err)
	}
	msg := func() protocol.Message {
		r, e := handle(db, hub, protocol.Request{Action: "send", Chat: hubChat, Target: edgeChat, Text: "ping"}, now)
		if e != nil {
			t.Fatal(e)
		}
		if r.Hint != "" {
			t.Fatalf("unexpected hint on cross-node send: %q", r.Hint)
		}
		return r.Message
	}()
	if r, e := handle(db, hub, protocol.Request{Action: "take", Project: "p1"}, now); e != nil || r.Message.ID != "" {
		t.Fatalf("hub leased edge message: %+v err=%v", r.Message, e)
	}
	taken, err := handle(db, edge, protocol.Request{Action: "take", Project: "p1"}, now)
	if err != nil || taken.Message.ID != msg.ID || taken.Message.Node != "hub" || taken.Message.Label != "🍊 от Antigravity · Hub" {
		t.Fatalf("unexpected edge delivery: %+v err=%v", taken.Message, err)
	}
	if _, err = handle(db, hub, protocol.Request{Action: "ack", Target: msg.ID}, now); err == nil {
		t.Fatal("hub acked edge lease")
	}
	if _, err = handle(db, edge, protocol.Request{Action: "ack", Target: msg.ID}, now); err != nil {
		t.Fatal(err)
	}
	// Title update from hub must not touch edge chat.
	if _, err = handle(db, hub, protocol.Request{Action: "titles", Project: "p1", Titles: map[string]*protocol.ChatInfo{edgeChat: {Title: "spoof"}}}, now); err != nil {
		t.Fatal(err)
	}
	listed, err := handle(db, edge, protocol.Request{Action: "list"}, now)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range listed.Chats {
		if c.ID == edgeChat && c.Title == "spoof" {
			t.Fatal("hub spoofed edge title")
		}
	}

	// Same agent across different nodes can create a remote chat.
	p := &pending{tasks: map[string]*task{}, refresh: map[string]time.Time{}}
	done := make(chan error, 1)
	create := protocol.Request{Action: "create", Chat: hubChat, Target: edgeChat, Title: "Remote task", Text: "hello"}
	go func() { _, e := p.query(db, hub, create); done <- e }()
	var job *protocol.Request
	for until := time.Now().Add(time.Second); job == nil && time.Now().Before(until); {
		if p.poll(hub, "p1") != nil {
			t.Fatal("hub polled edge create task")
		}
		job = p.poll(edge, "p1")
		if job == nil {
			time.Sleep(time.Millisecond)
		}
	}
	if job == nil {
		t.Fatal("edge did not receive create task")
	}
	if err = p.complete(hub, protocol.Request{Key: job.Key, Project: "p1", View: &protocol.View{ID: childChat}}); err == nil {
		t.Fatal("hub completed edge task")
	}
	if err = p.complete(edge, protocol.Request{Key: job.Key, Project: "p1", View: &protocol.View{ID: childChat}}); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	// Completion watch belongs only to edge.
	if r, e := handle(db, hub, protocol.Request{Action: "take", Project: "p1"}, time.Now().Unix()); e != nil || r.Watch != "" {
		t.Fatalf("hub got edge watch: %+v err=%v", r, e)
	}
	if r, e := handle(db, edge, protocol.Request{Action: "take", Project: "p1"}, time.Now().Unix()); e != nil || r.Watch != childChat {
		t.Fatalf("edge missed watch: %+v err=%v", r, e)
	}
	// Reply from edge carries Edge node label.
	reply, err := handle(db, edge, protocol.Request{Action: "reply", Chat: edgeChat, Target: msg.ID, Text: "pong"}, now+1)
	if err != nil {
		t.Fatal(err)
	}
	deliv, err := handle(db, hub, protocol.Request{Action: "take", Project: "p1"}, now+1)
	if err != nil || deliv.Message.ID != reply.Message.ID || deliv.Message.Node != "edge" || deliv.Message.Label != "🍊 от Antigravity · Edge" {
		t.Fatalf("unexpected hub reply delivery: %+v err=%v", deliv.Message, err)
	}
	// File locks conflict across nodes and report owner node.
	locked, err := handle(db, hub, protocol.Request{Action: "lock", Chat: hubChat, Paths: []string{"/srv/repo/a.go"}, TTL: 5}, now)
	if err != nil || len(locked.Locks) != 1 || locked.Locks[0].Node != "hub" {
		t.Fatalf("unexpected hub lock: %+v err=%v", locked, err)
	}
	conflict, err := handle(db, edge, protocol.Request{Action: "lock", Chat: edgeChat, Paths: []string{"/srv/repo/a.go"}, TTL: 5}, now)
	if err != nil || len(conflict.Conflicts) != 1 || conflict.Conflicts[0].Node != "hub" {
		t.Fatalf("expected cross-node lock conflict: %+v err=%v", conflict, err)
	}
}
