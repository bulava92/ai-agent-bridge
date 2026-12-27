package broker

import (
	"strings"
	"testing"
	"time"

	"mandarin/internal/protocol"
)

func TestCreateModel(t *testing.T) {
	platformPairs(t, func(t *testing.T, sender, peer string) {
		const child = "33333333-3333-4333-8333-333333333333"
		db, err := openDB(":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		p := &pending{tasks: map[string]*task{}}
		now := time.Now().Unix()
		for who, id := range map[string]string{sender: ownerID, peer: targetID} {
			if _, err := handle(db, local(who), protocol.Request{Action: "register", Chat: id, Project: who}, now); err != nil {
				t.Fatal(err)
			}
		}
		q := protocol.Request{Action: "create", Chat: ownerID, Target: targetID, Title: "Audit", Text: "Review changes", Model: "example-model"}
		run := func(rejectModel bool) (protocol.Response, error) {
			t.Helper()
			done := make(chan struct{})
			var r protocol.Response
			var failure error
			go func() { defer close(done); r, failure = p.query(db, local(sender), q) }()
			steps := []string{"create"}
			if peer != protocol.DeepSeek {
				steps = []string{"check-model", "create"}
			}
			for _, action := range steps {
				var job *protocol.Request
				for until := time.Now().Add(2 * time.Second); job == nil && time.Now().Before(until); {
					job = p.poll(local(peer), peer)
					if job == nil {
						time.Sleep(time.Millisecond)
					}
				}
				if job == nil || job.Action != action || job.Model != q.Model {
					t.Fatal("expected", action, job)
				}
				answer := protocol.View{ID: child}
				if action == "check-model" {
					if job.Text != "" {
						t.Fatal("prompt sent to model catalog")
					}
					answer = protocol.View{Model: q.Model}
					if rejectModel {
						answer = protocol.View{Error: "model unavailable"}
					}
				}
				if err := p.complete(local(peer), protocol.Request{Project: peer, Key: job.Key, View: &answer}); err != nil {
					t.Fatal(err)
				}
				if rejectModel {
					break
				}
			}
			<-done
			return r, failure
		}
		if peer != protocol.DeepSeek {
			if _, err := run(true); err == nil || err.Error() != "model unavailable" {
				t.Fatal("expected catalog refusal", err)
			}
		}
		r, err := run(false)
		if err != nil || r.View.ID != child || r.View.Model != q.Model {
			t.Fatal(r.View, err)
		}
		if _, err := handle(db, local(sender), protocol.Request{Action: "send", Chat: ownerID, Target: child, Text: "follow up"}, now); err != nil {
			t.Fatal(err)
		}
		take, err := handle(db, local(peer), protocol.Request{Action: "take", Project: peer}, now)
		if err != nil || take.Message.To != child || (peer == protocol.DeepSeek && take.Message.Model != q.Model) {
			t.Fatal("model binding", err)
		}
	})
}

func TestCreateEffortRestriction(t *testing.T) {
	db, err := openDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().Unix()
	for _, reg := range []struct {
		agent, chat string
	}{{protocol.Codex, ownerID}, {protocol.Antigravity, targetID}} {
		if _, err := handle(db, local(reg.agent), protocol.Request{Action: "register", Chat: reg.chat, Project: reg.agent}, now); err != nil {
			t.Fatal(err)
		}
	}
	p := &pending{tasks: map[string]*task{}}
	_, err = p.query(db, local(protocol.Codex), protocol.Request{Action: "create", Chat: ownerID, Target: targetID, Title: "T", Text: "P", Effort: "high"})
	if err == nil || !strings.Contains(err.Error(), "only supported for Codex") {
		t.Fatal("expected Codex-only effort error, got:", err)
	}
}

func TestCreationRateLimits(t *testing.T) {
	t.Setenv("MANDARIN_CREATE_LIMIT_MINUTE", "2")
	t.Setenv("MANDARIN_CREATE_LIMIT_10M", "3")
	t.Setenv("MANDARIN_CREATE_LIMIT_GLOBAL_10M", "5")
	db, err := openDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := int64(3000000)

	// Burst of 2 within a minute succeeds for sender A; 3rd hits minute limit with retry_after.
	if _, err := reserveCreation(db, "sender-a", now); err != nil {
		t.Fatal(err)
	}
	now += 5
	if _, err := reserveCreation(db, "sender-a", now); err != nil {
		t.Fatal(err)
	}
	if _, err := reserveCreation(db, "sender-a", now); err == nil || !strings.Contains(err.Error(), "creation rate limit reached (minute); retry after 55s") {
		t.Fatalf("expected minute limit with retry_after 55s, got %v", err)
	}
	// Independent coordinator B is not blocked by A's minute limit.
	if _, err := reserveCreation(db, "sender-b", now); err != nil {
		t.Fatal(err)
	}

	// After minute window passes completely, sender A gets its 3rd creation, then hits per-sender 10m limit.
	now += 60
	if _, err := reserveCreation(db, "sender-a", now); err != nil {
		t.Fatal(err)
	}
	if _, err := reserveCreation(db, "sender-a", now); err == nil || !strings.Contains(err.Error(), "creation rate limit reached (10m); retry after 535s") {
		t.Fatalf("expected 10m limit with retry_after 535s, got %v", err)
	}

	// Sender B takes the 5th global slot; sender C then hits global 10m limit.
	if _, err := reserveCreation(db, "sender-b", now); err != nil {
		t.Fatal(err)
	}
	if _, err := reserveCreation(db, "sender-c", now); err == nil || !strings.Contains(err.Error(), "creation rate limit reached (global); retry after 535s") {
		t.Fatalf("expected global limit with retry_after 535s, got %v", err)
	}

	// After 10m window passes, creation succeeds again.
	now += 535
	if _, err := reserveCreation(db, "sender-a", now); err != nil {
		t.Fatal(err)
	}
}
