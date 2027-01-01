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

func TestChatDelivery(t *testing.T) {
	const (
		a = "11111111-1111-4111-8111-111111111111"
		b = "22222222-2222-4222-8222-222222222222"
		n = "33333333-3333-4333-8333-333333333333"
	)
	now := int64(1000000)
	path := filepath.Join(t.TempDir(), "queue.sqlite")
	open := func() *sql.DB {
		db, err := openDB(path)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	defer func() { db.Close() }()
	must := func(agent string, q protocol.Request) protocol.Response {
		t.Helper()
		r, e := handle(db, local(agent), q, now)
		if e != nil {
			t.Fatal(q.Action, e)
		}
		return r
	}
	reject := func(agent string, q protocol.Request) {
		t.Helper()
		if _, e := handle(db, local(agent), q, now); e == nil {
			t.Fatal("unexpected success:", q.Action)
		}
	}
	for _, id := range []string{a, b} {
		must(protocol.Codex, protocol.Request{Action: "register", Chat: id, Project: "-"})
	}
	must(protocol.Antigravity, protocol.Request{Action: "register", Chat: n, Project: "p1"})
	reject(protocol.Antigravity, protocol.Request{Action: "register", Chat: a})
	reject(protocol.Codex, protocol.Request{Action: "send", Chat: a, Target: a, Text: "self"})
	reject(protocol.Codex, protocol.Request{Action: "send", Chat: a, Target: "other", Text: "unknown"})
	send := protocol.Request{Action: "send", Chat: b, Target: n, Text: "🍊 ping"}
	msg := must(protocol.Codex, send).Message
	if msg.ID == "" || must(protocol.Codex, send).Message.ID != msg.ID {
		t.Fatal("duplicate")
	}
	db.Close()
	db = open()
	take := func(project string) protocol.Message {
		return must(protocol.Antigravity, protocol.Request{Action: "take", Project: project}).Message
	}
	if take("p2").ID != "" || take("p1").ID != msg.ID || take("p1").ID != "" {
		t.Fatal("routing or lease")
	}
	must(protocol.Codex, protocol.Request{Action: "titles", Project: "-", Titles: map[string]*protocol.ChatInfo{b: {Title: "renamed"}}})
	ack := protocol.Request{Action: "ack", Target: msg.ID}
	reject(protocol.Codex, ack)
	now += 91
	if retry := take("p1"); retry.ID != msg.ID || retry.Label != "🍊 от Codex" {
		t.Fatal("lease or label changed")
	}
	must(protocol.Antigravity, protocol.Request{Action: "fail", Target: msg.ID})
	if take("p1").ID != "" {
		t.Fatal("backoff")
	}
	now += 21
	if take("p1").ID != msg.ID {
		t.Fatal("retry")
	}
	must(protocol.Antigravity, ack)
	if take("p1").ID != "" {
		t.Fatal("redelivered")
	}
	send.Chat = a
	other := must(protocol.Codex, send).Message
	reject(protocol.Antigravity, protocol.Request{Action: "reply", Chat: n, Target: other.ID, Text: "not delivered"})
	if take("p1").ID != other.ID {
		t.Fatal("second sender")
	}
	must(protocol.Antigravity, protocol.Request{Action: "ack", Target: other.ID})
	db.Close()
	db = open()
	inbox := must(protocol.Antigravity, protocol.Request{Action: "inbox", Chat: n}).Inbox
	if len(inbox) != 2 || inbox[0].ID != other.ID || inbox[1].ID != msg.ID || !inbox[0].Ambiguous || !inbox[1].Ambiguous ||
		inbox[1].Kind != "message" || inbox[1].Label != "🍊 от Codex" || inbox[1].From != b || inbox[1].Text != send.Text {
		t.Fatal("ambiguous deliveries", inbox)
	}
	answer := must(protocol.Antigravity, protocol.Request{Action: "reply", Chat: n, Target: inbox[1].ID, Text: "hello"}).Message
	if answer.To != b || answer.Reply != msg.ID {
		t.Fatal("wrong reply target")
	}
	reject(protocol.Codex, protocol.Request{Action: "reply", Chat: a, Target: answer.ID, Text: "wrong thread"})
	if len(must(protocol.Codex, protocol.Request{Action: "inbox", Chat: a}).Inbox) != 0 {
		t.Fatal("wrong inbox")
	}
	now += 86401
	if err := expire(db, time.Unix(now, 0)); err != nil {
		t.Fatal(err)
	}
	if must(protocol.Codex, protocol.Request{Action: "status", Chat: b, Target: answer.ID}).Message.Status != "expired" {
		t.Fatal("no expiry")
	}
	now += 7 * 86400
	if err := expire(db, time.Unix(now, 0)); err != nil {
		t.Fatal(err)
	}
	if len(must(protocol.Antigravity, protocol.Request{Action: "inbox", Chat: n}).Inbox) != 0 {
		t.Fatal("history retained")
	}
}

func platformPairs(t *testing.T, run func(*testing.T, string, string)) {
	agents := []string{protocol.Codex, protocol.Antigravity, protocol.DeepSeek}
	for _, a := range agents {
		for _, b := range agents {
			if a != b {
				t.Run(a+"-to-"+b, func(t *testing.T) { run(t, a, b) })
			}
		}
	}
}

func TestReplyLabels(t *testing.T) {
	runPair := func(t *testing.T, a, b string) {
		db, err := openDB(":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		run := func(agent string, q protocol.Request) protocol.Response {
			t.Helper()
			r, err := handle(db, local(agent), q, 100)
			if err != nil {
				t.Fatal(q.Action, err)
			}
			return r
		}
		for id, agent := range map[string]string{ownerID: a, targetID: b} {
			run(agent, protocol.Request{Action: "register", Chat: id, Project: agent})
			run(agent, protocol.Request{Action: "titles", Project: agent, Titles: map[string]*protocol.ChatInfo{id: {Title: agent}}})
		}
		deliver := func(sender, recipient string, q protocol.Request, title string) protocol.Message {
			t.Helper()
			sent := run(sender, q).Message
			m := run(recipient, protocol.Request{Action: "take", Project: recipient}).Message
			if m.ID != sent.ID || m.Label != protocol.MessageLabel(sender, title) || m.Reply != sent.Reply {
				t.Fatalf("wrong delivery: %+v", m)
			}
			run(recipient, protocol.Request{Action: "ack", Target: m.ID})
			return m
		}
		first := deliver(a, b, protocol.Request{Action: "send", Chat: ownerID, Target: targetID, Text: "request"}, a)
		answer := deliver(b, a, protocol.Request{Action: "reply", Chat: targetID, Target: first.ID, Text: "answer"}, b)
		inbox := run(a, protocol.Request{Action: "inbox", Chat: ownerID}).Inbox
		if len(inbox) != 1 || inbox[0].Label != answer.Label || inbox[0].Reply != first.ID || inbox[0].From != targetID {
			t.Fatal("lost reply identity", inbox)
		}
		deliver(a, b, protocol.Request{Action: "reply", Chat: ownerID, Target: answer.ID, Text: "follow-up"}, a)
		run(b, protocol.Request{Action: "titles", Project: b, Titles: map[string]*protocol.ChatInfo{targetID: {Title: a}}})
		deliver(b, a, protocol.Request{Action: "send", Chat: targetID, Target: ownerID, Text: "same title"}, a)
	}
	platformPairs(t, runPair)
	for _, agent := range []string{protocol.Codex, protocol.Antigravity, protocol.DeepSeek} {
		t.Run(agent+"-to-"+agent+"-blocked", func(t *testing.T) {
			db, err := openDB(filepath.Join(t.TempDir(), "bridge.sqlite"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, id := range []string{ownerID, targetID} {
				if _, err := handle(db, local(agent), protocol.Request{Action: "register", Chat: id, Project: agent}, 100); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := handle(db, local(agent), protocol.Request{Action: "send", Chat: ownerID, Target: targetID, Text: "blocked"}, 100); err == nil {
				t.Fatal("expected same-platform same-node send to be rejected")
			}
		})
	}
	t.Run("ack-only-blocked", func(t *testing.T) {
		for _, text := range []string{"ок", "Ок, принято!", "задачу приняла", "взял в работу, начинаю делать", "Спасибо!", "👍", "Got it, thanks!"} {
			if !isAckOnly(text) {
				t.Fatalf("expected ack-only to be blocked: %q", text)
			}
		}
		for _, text := range []string{"Приняла, вот план: правим broker.go", "План: шаг 1, шаг 2", "Готово", "Ок, но уточни ветку", "Тест"} {
			if isAckOnly(text) {
				t.Fatalf("expected substantive message to pass: %q", text)
			}
		}
	})
}

func TestDirectConversationLimits(t *testing.T) {
	const (
		a = "11111111-1111-4111-8111-111111111111"
		b = "22222222-2222-4222-8222-222222222222"
		c = "33333333-3333-4333-8333-333333333333"
	)
	t.Setenv("MANDARIN_LIMIT_MINUTE", "2")
	t.Setenv("MANDARIN_LIMIT_PAIR_10M", "3")
	t.Setenv("MANDARIN_LIMIT_HOPS", "2")
	now := int64(2000000)
	db, err := openDB(filepath.Join(t.TempDir(), "limits.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	must := func(agent string, q protocol.Request) protocol.Response {
		t.Helper()
		r, e := handle(db, local(agent), q, now)
		if e != nil {
			t.Fatal(q.Action, e)
		}
		return r
	}
	must(protocol.Codex, protocol.Request{Action: "register", Chat: a, Project: "-"})
	must(protocol.Antigravity, protocol.Request{Action: "register", Chat: b, Project: "p1"})
	must(protocol.Codex, protocol.Request{Action: "register", Chat: c, Project: "-"})

	// Minute limit is per-sender and includes retry_after.
	m1 := must(protocol.Codex, protocol.Request{Action: "send", Chat: a, Target: b, Text: "msg 1"}).Message
	now += 10
	must(protocol.Codex, protocol.Request{Action: "send", Chat: a, Target: b, Text: "msg 2"})
	if _, err := handle(db, local(protocol.Codex), protocol.Request{Action: "send", Chat: a, Target: b, Text: "msg 3"}, now); err == nil || !strings.Contains(err.Error(), "rate limit reached (minute); retry after 50s") {
		t.Fatalf("expected minute limit with retry_after 50s, got %v", err)
	}
	// Another sender is not blocked by a's minute limit.
	must(protocol.Codex, protocol.Request{Action: "send", Chat: c, Target: b, Text: "other sender"})

	// After minute window passes, pair 10m limit kicks in on 4th message in pair a<->b.
	now += 50
	must(protocol.Antigravity, protocol.Request{Action: "take", Project: "p1"})
	must(protocol.Antigravity, protocol.Request{Action: "ack", Target: m1.ID})
	m2 := must(protocol.Antigravity, protocol.Request{Action: "reply", Chat: b, Target: m1.ID, Text: "reply 1"}).Message
	if _, err := handle(db, local(protocol.Codex), protocol.Request{Action: "send", Chat: a, Target: b, Text: "msg 4"}, now); err == nil || !strings.Contains(err.Error(), "pair rate limit reached; retry after 540s") {
		t.Fatalf("expected pair limit with retry_after 540s, got %v", err)
	}

	// After 10m window passes, reply depth (hops > 2) is enforced independently.
	now += 540
	must(protocol.Codex, protocol.Request{Action: "take", Project: "-"})
	must(protocol.Codex, protocol.Request{Action: "ack", Target: m2.ID})
	if _, err := handle(db, local(protocol.Codex), protocol.Request{Action: "reply", Chat: a, Target: m2.ID, Text: "reply 2"}, now); err == nil || !strings.Contains(err.Error(), "reply chain depth limit reached") {
		t.Fatalf("expected hops limit error, got %v", err)
	}
	// Fresh send resets hops and succeeds.
	must(protocol.Codex, protocol.Request{Action: "send", Chat: a, Target: b, Text: fmt.Sprintf("fresh %d", now)})
}

func TestMissingChatReprobeAndRegisterRestoreIsolatedByScope(t *testing.T) {
	db, err := openDB(filepath.Join(t.TempDir(), "bridge.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const (
		chatA = "11111111-1111-4111-8111-111111111111"
		chatB = "22222222-2222-4222-8222-222222222222"
		other = "33333333-3333-4333-8333-333333333333"
	)
	now := int64(1000)
	whoA := local(protocol.Antigravity)
	whoOther := local(protocol.Codex)

	if _, err := handle(db, whoA, protocol.Request{Action: "register", Chat: chatA, Project: "p1"}, now); err != nil {
		t.Fatal(err)
	}
	if _, err := handle(db, whoA, protocol.Request{Action: "register", Chat: chatB, Project: "p1"}, now); err != nil {
		t.Fatal(err)
	}
	if _, err := handle(db, whoOther, protocol.Request{Action: "register", Chat: other, Project: "p2"}, now); err != nil {
		t.Fatal(err)
	}

	// Two confirmed misses hide chatA and chatB, plus other in its own scope.
	for i := 0; i < 2; i++ {
		if _, err := handle(db, whoA, protocol.Request{Action: "titles", Project: "p1", Titles: map[string]*protocol.ChatInfo{chatA: nil, chatB: nil}}, now); err != nil {
			t.Fatal(err)
		}
		if _, err := handle(db, whoOther, protocol.Request{Action: "titles", Project: "p2", Titles: map[string]*protocol.ChatInfo{other: nil}}, now); err != nil {
			t.Fatal(err)
		}
	}

	visible := func() map[string]bool {
		res, err := handle(db, whoA, protocol.Request{Action: "list"}, now)
		if err != nil {
			t.Fatal(err)
		}
		m := map[string]bool{}
		for _, c := range res.Chats {
			m[c.ID] = true
		}
		return m
	}
	if vis := visible(); vis[chatA] || vis[chatB] || vis[other] {
		t.Fatalf("expected all 3 hidden after 2 misses, got %+v", vis)
	}

	// Re-registering chatA by its owner immediately restores visibility without touching chatB or other scope.
	if _, err := handle(db, whoA, protocol.Request{Action: "register", Chat: chatA, Project: "p1"}, now+1); err != nil {
		t.Fatal(err)
	}
	if vis := visible(); !vis[chatA] || vis[chatB] || vis[other] {
		t.Fatalf("expected only chatA restored after owner register, got %+v", vis)
	}
	// Wrong agent cannot re-register other chat to reset misses.
	if _, err := handle(db, whoA, protocol.Request{Action: "register", Chat: other, Project: "p2"}, now+1); err == nil {
		t.Fatal("expected foreign agent register to fail")
	}

	// Bounded re-probe includes chatB (misses>=2) only in its own scope, not other scope;
	// subsequent positive title restores chatB without affecting other.
	p := &pending{
		refresh: map[string]time.Time{},
		reprobe: map[string]time.Time{},
	}
	ids := p.refreshIDs(db, whoA, "p1")
	hasA, hasB, hasOther := false, false, false
	for _, id := range ids {
		if id == chatA {
			hasA = true
		}
		if id == chatB {
			hasB = true
		}
		if id == other {
			hasOther = true
		}
	}
	if !hasA || !hasB || hasOther {
		t.Fatalf("reprobe refreshIDs = %v, want chatA+chatB only (not other)", ids)
	}
	// Next minute refresh skips missing chatB until missingReprobeInterval elapses.
	p.refresh[whoA.agent+"/"+whoA.node+"/p1"] = time.Now().Add(-2 * time.Minute)
	ids2 := p.refreshIDs(db, whoA, "p1")
	for _, id := range ids2 {
		if id == chatB {
			t.Fatalf("expected chatB skipped between reprobe windows, got %v", ids2)
		}
	}
	// Positive title from re-probe restores chatB; other remains hidden.
	if _, err := handle(db, whoA, protocol.Request{Action: "titles", Project: "p1", Titles: map[string]*protocol.ChatInfo{chatB: {Title: "Restored B"}}}, now+2); err != nil {
		t.Fatal(err)
	}
	if vis := visible(); !vis[chatA] || !vis[chatB] || vis[other] {
		t.Fatalf("expected chatA+chatB visible and other still hidden, got %+v", vis)
	}
}
