package broker

import (
	"path/filepath"
	"testing"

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
	if _, err := handle(db, local(protocol.Codex), archive, 10); err == nil {
		t.Fatal("foreign archive")
	}
	run(protocol.Antigravity, protocol.Request{Action: "archive", Chat: targetID, Target: targetID})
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
	if _, _, err := permission(db, local(protocol.Codex), protocol.Request{Action: "create", Chat: ownerID, Target: targetID}); err == nil {
		t.Fatal("archived reference")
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
