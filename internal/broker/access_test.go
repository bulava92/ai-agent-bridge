package broker

import (
	"testing"
	"time"

	"mandarin/internal/protocol"
)

func TestHistoryAccess(t *testing.T) {
	t.Setenv("MANDARIN_CREATE_LIMIT_MINUTE", "1")
	platformPairs(t, testHistoryAccess)
}

func testHistoryAccess(t *testing.T, sender, recipient string) {
	const a = "11111111-1111-4111-8111-111111111111"
	const b = "22222222-2222-4222-8222-222222222222"
	const child = "33333333-3333-4333-8333-333333333333"
	db, err := openDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	p := &pending{tasks: map[string]*task{}}
	for who, id := range map[string]string{sender: a, recipient: b} {
		if _, err := handle(db, local(who), protocol.Request{Action: "register", Chat: id, Project: who}, 1); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := handle(db, local(sender), protocol.Request{Action: "titles", Project: sender, Titles: map[string]*protocol.ChatInfo{a: {Title: "Обзор"}}}, 1); err != nil {
		t.Fatal(err)
	}
	read := protocol.Request{Action: "read", Chat: a, Target: b}
	if !readable(db, b, a) || !readable(db, a, b) {
		t.Fatal("registered history should be readable by default")
	}
	share := protocol.Request{Action: "share", Chat: b, Target: a}
	if _, err := p.query(db, local(sender), share); err == nil {
		t.Fatal("forged share")
	}
	dispatch := func(q protocol.Request, reply protocol.View, revoke bool) error {
		done := make(chan error, 1)
		go func() { _, e := p.query(db, local(sender), q); done <- e }()
		var job *protocol.Request
		for until := time.Now().Add(time.Second); job == nil && time.Now().Before(until); {
			if p.poll(local(recipient), "other") != nil {
				t.Fatal("wrong project")
			}
			job = p.poll(local(recipient), recipient)
			if job == nil {
				time.Sleep(time.Millisecond)
			}
		}
		if job == nil || p.poll(local(recipient), recipient) != nil {
			t.Fatal("missing or duplicate lease")
		}
		if q.Action == "create" && job.Text != protocol.MessageLabel(sender, "Обзор")+"\n"+q.Text {
			t.Fatal("wrong creator signature", job.Text)
		}
		if revoke {
			block := share
			block.Action = "revoke"
			if _, err := p.query(db, local(recipient), block); err != nil {
				t.Fatal(err)
			}
		}
		response := protocol.Request{Key: job.Key, Project: recipient, View: &reply}
		if p.complete(local(sender), response) == nil {
			t.Fatal("foreign response")
		}
		if err := p.complete(local(recipient), response); err != nil {
			t.Fatal(err)
		}
		return <-done
	}
	if err := dispatch(read, protocol.View{ID: b}, true); err == nil {
		t.Fatal("read after revoke")
	}
	if _, err := p.query(db, local(sender), read); err == nil {
		t.Fatal("read after explicit opt-out")
	}
	create := protocol.Request{Action: "create", Chat: a, Target: b, Title: "test", Text: "hello"}
	if err := dispatch(create, protocol.View{ID: child}, false); err != nil {
		t.Fatal(err)
	}
	if !readable(db, child, a) || !readable(db, a, child) || readable(db, b, a) || !readable(db, b, child) {
		t.Fatal("wrong history scope")
	}
	if _, err := p.query(db, local(recipient), share); err != nil || !readable(db, b, a) {
		t.Fatal("explicit share did not restore access", err)
	}
	if _, _, err := permission(db, local(recipient), protocol.Request{Action: "read", Chat: b, Target: child}); err != nil {
		t.Fatal("same-platform history", err)
	}
	if r, err := handle(db, local(recipient), protocol.Request{Action: "take", Project: recipient}, time.Now().Unix()); err != nil || r.Watch != child {
		t.Fatal("creation did not schedule its completion check", err)
	}
	if _, err := p.query(db, local(sender), create); err == nil {
		t.Fatal("creation limit")
	}
	origin, err := handle(db, local(recipient), protocol.Request{Action: "origin", Chat: child}, 1)
	if err != nil || origin.Message.From != a || origin.Message.To != child {
		t.Fatal("missing creator", err)
	}
	if _, err = handle(db, local(recipient), protocol.Request{Action: "origin", Chat: b}, 1); err == nil {
		t.Fatal("reference is not a child")
	}
	if _, err := handle(db, local(recipient), protocol.Request{Action: "send", Chat: child, Target: a, Text: "ready"}, 2); err != nil {
		t.Fatal(err)
	}
	delivery, err := handle(db, local(sender), protocol.Request{Action: "take", Project: sender}, 3)
	if err != nil || delivery.Message.Label != protocol.MessageLabel(recipient, create.Title) {
		t.Fatal("missing child title before refresh", delivery.Message.Label, err)
	}
	create.Chat, create.Target = child, a
	const grandchild = "44444444-4444-4444-8444-444444444444"
	go func() {
		for {
			if job := p.poll(local(sender), sender); job != nil {
				_ = p.complete(local(sender), protocol.Request{Key: job.Key, Project: sender, View: &protocol.View{ID: grandchild}})
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	nested, err := p.query(db, local(recipient), create)
	if err != nil || nested.View == nil || nested.View.ID != grandchild {
		t.Fatal("expected child chat to create within rate limit", nested, err)
	}
	if _, err := p.query(db, local(recipient), create); err == nil {
		t.Fatal("expected per-sender creation rate limit")
	}
}
