package broker

import (
	"path/filepath"
	"testing"
	"time"

	"mandarin/internal/protocol"
)

const (
	ownerID  = "11111111-1111-4111-8111-111111111111"
	targetID = "22222222-2222-4222-8222-222222222222"
)

func TestArchiveDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "archive.sqlite")
	db, err := openDB(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	run := func(agent string, q protocol.Request) protocol.Response {
		t.Helper()
		r, err := handle(db, local(agent), q, 10)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	check := func(active, archived bool) {
		t.Helper()
		for flag, want := range map[bool]bool{false: active, true: archived} {
			found := false
			for _, c := range run(protocol.Codex, protocol.Request{Action: "list", Archived: flag}).Chats {
				if c.ID == targetID {
					found = true
				}
			}
			if found != want {
				t.Fatalf("archived=%t found=%t", flag, found)
			}
		}
	}
	run(protocol.Codex, protocol.Request{Action: "register", Chat: ownerID, Project: "-"})
	reg := protocol.Request{Action: "register", Chat: targetID, Project: "p"}
	run(protocol.Antigravity, reg)
	send := protocol.Request{Action: "send", Chat: ownerID, Target: targetID, Text: "pending"}
	msg := run(protocol.Codex, send).Message
	archive := protocol.Request{Action: "archive", Chat: ownerID, Target: targetID}
	run(protocol.Codex, archive)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = openDB(path)
	if err != nil {
		t.Fatal(err)
	}
	run(protocol.Antigravity, reg)
	check(false, true)
	if _, err := handle(db, local(protocol.Codex), send, 10); err == nil {
		t.Fatal("archived destination")
	}
	take := protocol.Request{Action: "take", Project: "p"}
	if run(protocol.Antigravity, take).Message.ID != "" {
		t.Fatal("leased during archive")
	}
	if _, _, err := permission(db, local(protocol.Codex), protocol.Request{Action: "create", Chat: ownerID, Target: targetID}); err != nil {
		t.Fatal("archived reference should be allowed for create", err)
	}
	if _, _, err := permission(db, local(protocol.Codex), protocol.Request{Action: "read", Chat: ownerID, Target: targetID}); err != nil {
		t.Fatal("archive blocks reading", err)
	}
	if _, err := db.Exec("INSERT INTO creations(sender,child) VALUES(?,?)", ownerID, targetID); err != nil {
		t.Fatal(err)
	}
	restore := protocol.Request{Action: "restore", Chat: ownerID, Target: targetID}
	run(protocol.Codex, restore)
	check(true, false)
	if run(protocol.Antigravity, take).Message.ID != msg.ID {
		t.Fatal("queue not restored")
	}
	missing := protocol.Request{Action: "titles", Project: "p", Titles: map[string]*protocol.ChatInfo{targetID: nil}}
	run(protocol.Codex, missing)
	run(protocol.Antigravity, missing)
	check(true, false)
	run(protocol.Antigravity, missing)
	check(false, false)
	if _, err := handle(db, local(protocol.Codex), restore, 10); err == nil {
		t.Fatal("restored absent chat")
	}
	present := protocol.Request{Action: "titles", Project: "p", Titles: map[string]*protocol.ChatInfo{targetID: {}}}
	run(protocol.Antigravity, present)
	check(true, false)
	run(protocol.Codex, archive)
	run(protocol.Antigravity, missing)
	run(protocol.Antigravity, missing)
	check(false, false)
	run(protocol.Antigravity, present)
	check(false, true)
}

func TestArchiveSyncAntigravity(t *testing.T) {
	db, err := openDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	codex, agy := local(protocol.Codex), actor{protocol.Antigravity, "mac"}
	if _, err := handle(db, codex, protocol.Request{Action: "register", Chat: ownerID, Project: "-"}, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := handle(db, agy, protocol.Request{Action: "register", Chat: targetID, Project: "p"}, 10); err != nil {
		t.Fatal(err)
	}
	p := &pending{tasks: map[string]*task{}, refresh: map[string]time.Time{}}
	req := protocol.Request{Action: "archive", Chat: ownerID, Target: targetID}
	run := func(action string, reply protocol.View) error {
		t.Helper()
		q := req
		q.Action = action
		done := make(chan error, 1)
		go func() { _, e := p.archive(db, codex, q, 12); done <- e }()
		var job *protocol.Request
		for until := time.Now().Add(time.Second); job == nil && time.Now().Before(until); time.Sleep(time.Millisecond) {
			job = p.poll(agy, "p")
		}
		if job == nil || job.Action != action || job.Target != targetID {
			t.Fatalf("unexpected job: %+v", job)
		}
		if err := p.complete(agy, protocol.Request{Key: job.Key, Project: "p", View: &reply}); err != nil {
			t.Fatal(err)
		}
		return <-done
	}
	archived := func() bool {
		var a bool
		if err := db.QueryRow("SELECT archived FROM directory WHERE id=?", targetID).Scan(&a); err != nil {
			t.Fatal(err)
		}
		return a
	}
	if err := run("archive", protocol.View{Error: "fail"}); err == nil || archived() {
		t.Fatal("adapter failure must not archive")
	}
	if err := run("archive", protocol.View{ID: targetID}); err != nil || !archived() {
		t.Fatalf("archive failed: %v", err)
	}
	if err := run("restore", protocol.View{ID: targetID}); err != nil || archived() {
		t.Fatalf("restore failed: %v", err)
	}
}

func TestTitlesSyncArchived(t *testing.T) {
	db, err := openDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := handle(db, local(protocol.Codex), protocol.Request{Action: "register", Chat: targetID, Project: "-"}, 10); err != nil {
		t.Fatal(err)
	}
	archived := func() bool {
		var a bool
		if err := db.QueryRow("SELECT archived FROM directory WHERE id=?", targetID).Scan(&a); err != nil {
			t.Fatal(err)
		}
		return a
	}
	tTrue, tFalse := true, false
	if _, err := handle(db, local(protocol.Codex), protocol.Request{Action: "titles", Project: "-", Titles: map[string]*protocol.ChatInfo{
		targetID: {Title: "T", Archived: &tTrue},
	}}, 11); err != nil || !archived() {
		t.Fatalf("expected titles to sync archived=true, err=%v archived=%t", err, archived())
	}
	// Nil Archived must preserve existing state.
	if _, err := handle(db, local(protocol.Codex), protocol.Request{Action: "titles", Project: "-", Titles: map[string]*protocol.ChatInfo{
		targetID: {Title: "T2"},
	}}, 12); err != nil || !archived() {
		t.Fatalf("nil Archived changed archived state, err=%v archived=%t", err, archived())
	}
	if _, err := handle(db, local(protocol.Codex), protocol.Request{Action: "titles", Project: "-", Titles: map[string]*protocol.ChatInfo{
		targetID: {Title: "T2", Archived: &tFalse},
	}}, 13); err != nil || archived() {
		t.Fatalf("expected titles to sync archived=false, err=%v archived=%t", err, archived())
	}
}
