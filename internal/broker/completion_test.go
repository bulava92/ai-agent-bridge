package broker

import (
	"path/filepath"
	"testing"

	"mandarin/internal/protocol"
)

func TestCompletionDelivery(t *testing.T) {
	platformPairs(t, func(t *testing.T, creator, agent string) {
		path := filepath.Join(t.TempDir(), "queue.sqlite")
		db, err := openDB(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { db.Close() }()
		now := int64(1000)
		run := func(who string, q protocol.Request) protocol.Response {
			t.Helper()
			r, err := handle(db, local(who), q, now)
			if err != nil {
				t.Fatal(err)
			}
			return r
		}
		run(agent, protocol.Request{Action: "register", Chat: targetID, Project: agent})
		run(creator, protocol.Request{Action: "register", Chat: ownerID, Project: creator})
		if _, err := db.Exec("INSERT INTO creations(sender,child) VALUES(?,?)", ownerID, targetID); err != nil {
			t.Fatal(err)
		}
		check := protocol.Request{Action: "take", Project: agent}
		if run(agent, check).Watch != "" {
			t.Fatal("retroactive notification")
		}
		if _, err := db.Exec("INSERT INTO completions(child,title,ready) VALUES(?,?,?)", targetID, "Аудит", now); err != nil {
			t.Fatal(err)
		}
		if run(creator, check).Watch != "" || run(agent, protocol.Request{Action: "take", Project: "other"}).Watch != "" ||
			run(agent, check).Watch != targetID || run(agent, check).Watch != "" {
			t.Fatal("incorrect project or schedule")
		}
		done := protocol.Request{Action: "finished", Target: targetID, Project: agent, Text: "ready"}
		run(creator, done)
		run(creator, protocol.Request{Action: "archive", Chat: ownerID, Target: targetID})
		run(agent, done)
		if len(run(creator, protocol.Request{Action: "inbox", Chat: ownerID}).Inbox) != 0 {
			t.Fatal("notification for archived chat")
		}
		run(creator, protocol.Request{Action: "restore", Chat: ownerID, Target: targetID})
		db.Close()
		db, err = openDB(path)
		if err != nil {
			t.Fatal(err)
		}
		now += 15
		if run(agent, check).Watch != targetID {
			t.Fatal("watch lost on restart")
		}
		run(agent, done)
		now += 90
		run(agent, done)
		inbox := run(creator, protocol.Request{Action: "inbox", Chat: ownerID}).Inbox
		if len(inbox) != 1 || inbox[0].From != targetID || inbox[0].Kind != "completion" || inbox[0].Text != "Ответ готов в чате «Аудит»." || run(agent, check).Watch != "" {
			t.Fatalf("expected a single result notice: %+v", inbox)
		}
		if _, err := (&pending{}).query(db, local(agent), protocol.Request{Action: "revoke", Chat: targetID, Target: ownerID}); err != nil {
			t.Fatal(err)
		}
		if run(creator, protocol.Request{Action: "take", Project: creator}).Message.ID != "" {
			t.Fatal("delivery after revoke")
		}
	})
}

func TestCompletionSuppressedAfterDirectMessage(t *testing.T) {
	const thirdID = "33333333-3333-4333-8333-333333333333"
	db, err := openDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := int64(1000)
	run := func(who string, q protocol.Request) protocol.Response {
		t.Helper()
		r, err := handle(db, local(who), q, now)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	run(protocol.Antigravity, protocol.Request{Action: "register", Chat: ownerID, Project: "p"})
	run(protocol.Antigravity, protocol.Request{Action: "register", Chat: thirdID, Project: "p"})
	run(protocol.Codex, protocol.Request{Action: "register", Chat: targetID, Project: "-"})
	if _, err := db.Exec("INSERT INTO creations(sender,child) VALUES(?,?)", ownerID, targetID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO completions(child,title,ready) VALUES(?,?,?)", targetID, "Приёмка", now); err != nil {
		t.Fatal(err)
	}

	// Sending to an unrelated chat must keep the completion watch for the creator.
	run(protocol.Codex, protocol.Request{Action: "send", Chat: targetID, Target: thirdID, Text: "Статус для третьего чата"})
	if got := run(protocol.Codex, protocol.Request{Action: "take", Project: "-"}).Watch; got != targetID {
		t.Fatalf("unrelated send cancelled watch: %q", got)
	}

	// Direct verdict to the creator suppresses the duplicate completion push and stops watching.
	run(protocol.Codex, protocol.Request{Action: "send", Chat: targetID, Target: ownerID, Text: "ПРИНЯТО: все проверки зелёные"})
	now += 30
	if got := run(protocol.Codex, protocol.Request{Action: "take", Project: "-"}).Watch; got != "" {
		t.Fatalf("watch still active after direct send: %q", got)
	}
	run(protocol.Codex, protocol.Request{Action: "finished", Target: targetID, Project: "-", Text: "ready"})
	inbox := run(protocol.Antigravity, protocol.Request{Action: "inbox", Chat: ownerID}).Inbox
	if len(inbox) != 1 || inbox[0].Kind != "message" || inbox[0].Text != "ПРИНЯТО: все проверки зелёные" {
		t.Fatalf("expected only the explicit verdict in inbox, got %+v", inbox)
	}

	// Pre-existing completion row with an already-sent direct message is also suppressed on finished.
	if _, err := db.Exec("INSERT INTO completions(child,title,ready) VALUES(?,?,?)", targetID, "Приёмка", now); err != nil {
		t.Fatal(err)
	}
	run(protocol.Codex, protocol.Request{Action: "finished", Target: targetID, Project: "-", Text: "ready"})
	inbox = run(protocol.Antigravity, protocol.Request{Action: "inbox", Chat: ownerID}).Inbox
	if len(inbox) != 1 {
		t.Fatalf("unexpected duplicate completion notice: %+v", inbox)
	}
}
