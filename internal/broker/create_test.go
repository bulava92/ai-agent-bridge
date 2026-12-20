package broker

import (
	"strings"
	"testing"
	"time"

	"mandarin/internal/protocol"
)

func TestCreateReview(t *testing.T) {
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
			if _, err := handle(db, who, protocol.Request{Action: "register", Chat: id, Project: who}, now); err != nil {
				t.Fatal(err)
			}
		}
		q := protocol.Request{Action: "create-review", Chat: ownerID, Target: targetID, Title: "Audit", Scope: "/srv/projects/example", Text: "Review\n" + strings.Repeat("я", 1700), Approval: "да", Rights: "edit"}
		if _, err := p.delegate(db, sender, q); err == nil {
			t.Fatal("edit allowed")
		}
		q.Rights = "review"
		q.Model = "review-model"
		proof := protocol.View{ID: ownerID, Instruction: "turn", At: now, Question: "Разрешаешь ревью?"}
		run := func(response protocol.View) (protocol.Response, error) {
			t.Helper()
			done := make(chan struct{})
			var r protocol.Response
			var failure error
			go func() { defer close(done); r, failure = p.delegate(db, sender, q) }()
			for _, step := range []struct {
				who, action string
				answer      protocol.View
			}{
				{sender, "verify", proof}, {peer, "preflight", protocol.View{ID: targetID}}, {peer, "prepare-review", response},
			} {
				var job *protocol.Request
				for until := time.Now().Add(2 * time.Second); job == nil && time.Now().Before(until); {
					job = p.poll(step.who, step.who)
					if job == nil {
						time.Sleep(time.Millisecond)
					}
				}
				if job == nil || job.Action != step.action {
					t.Fatal("expected", step.action, job)
				}
				if step.who == peer && (job.Text != "" || job.Approval != "") {
					t.Fatal("early disclosure")
				}
				if step.action == "prepare-review" {
					if job.Model != q.Model {
						t.Fatal("model lost")
					}
					var count int
					if err := db.QueryRow("SELECT count(*) FROM issued WHERE instruction=? AND grant_id IS NULL", proof.Instruction).Scan(&count); err != nil || count != 1 {
						t.Fatal("reservation", count, err)
					}
				}
				if err := p.complete(step.who, protocol.Request{Project: step.who, Key: job.Key, View: &step.answer}); err != nil {
					t.Fatal(err)
				}
			}
			<-done
			return r, failure
		}
		if _, err := run(protocol.View{Error: "adapter timeout"}); err == nil {
			t.Fatal("failed creation accepted")
		}
		if _, err := issue(db, sender, q, []string{"review"}, proof, now); err == nil || !strings.Contains(err.Error(), "already issued") {
			t.Fatal("reissued after timeout", err)
		}
		if _, err := db.Exec("UPDATE creations SET created=created-31"); err != nil {
			t.Fatal(err)
		}
		proof.Instruction = "next"
		r, err := run(protocol.View{ID: child})
		if err != nil || r.View.ID != child || r.View.GrantID == "" {
			t.Fatal(r.View, err)
		}
		id := r.View.GrantID
		var regular int
		if err := db.QueryRow("SELECT count(*) FROM completions").Scan(&regular); err != nil || regular != 0 {
			t.Fatal("duplicate watch", err)
		}
		take, err := handle(db, peer, protocol.Request{Action: "take", Project: peer}, now+1)
		m := take.Message
		if r.View.Model != q.Model || (peer == protocol.DeepSeek && m.Model != q.Model) {
			t.Fatal("model binding")
		}
		if err != nil || m.ID != id || m.To != child || m.From != ownerID || (m.StartTitle == q.Title) != (peer != protocol.Antigravity) {
			t.Fatal("delivery", err, m.ID, m.StartTitle)
		}
		grant, err := handle(db, peer, protocol.Request{Action: "grant", Chat: child, Target: id}, now+1)
		if err != nil || grant.Grant.Rights != "review" || grant.Grant.Task != q.Text || grant.Grant.Approval != "Вопрос агента: "+proof.Question+"\nОтвет пользователя: да" {
			t.Fatal("bad grant", err)
		}
		if _, err := issue(db, sender, q, []string{"review"}, proof, now+1); err == nil {
			t.Fatal("reused review")
		}
	})
}
