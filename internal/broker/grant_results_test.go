package broker

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"mandarin/internal/protocol"
)

func TestGrantLifecycle(t *testing.T) {
	platformPairs(t, func(t *testing.T, sender, peer string) {
		path := filepath.Join(t.TempDir(), "queue.sqlite")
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
		const third = "33333333-3333-4333-8333-333333333333"
		for id, a := range map[string]string{ownerID: sender, targetID: peer, third: peer} {
			run(a, protocol.Request{Action: "register", Chat: id, Project: a})
		}
		p := &pending{tasks: map[string]*task{}}
		q := protocol.Request{Action: "preflight", Chat: ownerID, Target: targetID, Rights: "review", Scope: "/srv/projects/example", Text: "Review changes"}
		exchange := func(call func() error, action string, answer protocol.View) error {
			t.Helper()
			done := make(chan error, 1)
			go func() { done <- call() }()
			for until := time.Now().Add(2 * time.Second); time.Now().Before(until); {
				if job := p.poll(peer, peer); job != nil {
					if job.Action != action || job.Target != targetID || job.Approval != "" || job.Text != "" {
						t.Fatal("unexpected worker request", job)
					}
					if action == "grant-result" && job.Offset != 6 {
						t.Fatal("result not pinned to final answer", job.Offset)
					}
					if e := p.complete(peer, protocol.Request{Project: peer, Key: job.Key, View: &answer}); e != nil {
						t.Fatal(e)
					}
					return <-done
				}
				select {
				case err := <-done:
					t.Fatal("no worker request", err)
				default:
				}
				time.Sleep(time.Millisecond)
			}
			t.Fatal("worker timeout")
			return nil
		}
		preflight := func() error { _, err := p.delegate(db, sender, q); return err }
		if exchange(preflight, "preflight", protocol.View{ID: targetID}) != nil || exchange(preflight, "preflight", protocol.View{Error: "missing"}) == nil {
			t.Fatal("preflight")
		}
		var count int
		if err := db.QueryRow("SELECT (SELECT count(*) FROM messages)+(SELECT count(*) FROM issued)").Scan(&count); err != nil || count != 0 {
			t.Fatal("preflight consumed permission")
		}
		q.Action = "delegate"
		q.Approval = "private approval"
		r, e := issue(db, sender, q, []string{"review"}, protocol.View{ID: ownerID, At: now, Instruction: "review"}, now)
		if e != nil {
			t.Fatal(e)
		}
		id := r.Message.ID
		list := func(a, chat string) []protocol.Grant {
			return run(a, protocol.Request{Action: "grants", Chat: chat}).Grants
		}
		if len(list(peer, third)) != 0 || len(list(sender, ownerID)) != 1 || list(peer, targetID)[0].Approval != "" {
			t.Fatal("list scope or approval leak")
		}
		take := protocol.Request{Action: "take", Project: peer}
		run(peer, take)
		run(peer, protocol.Request{Action: "ack", Target: id})
		claim := run(peer, protocol.Request{Action: "claim", Chat: targetID, Target: id, Rights: q.Rights, Scope: q.Scope, Text: q.Text})
		if list(sender, ownerID)[0].State != "claimed" {
			t.Fatal("missing claim")
		}
		finish := protocol.Request{Action: "finish", Chat: targetID, Target: id, Offset: 4}
		if peer == protocol.Antigravity {
			finish.Fingerprint = protocol.Fingerprint("original input")
		}
		now += grantWindow + 1
		claimed := list(peer, targetID)[0]
		completed := run(peer, finish)
		for _, g := range []protocol.Grant{*claim.Grant, claimed, *completed.Grant} {
			data, err := json.Marshal(g)
			var fields map[string]any
			if err != nil || json.Unmarshal(data, &fields) != nil {
				t.Fatal("invalid grant JSON")
			}
			accepted, present := fields["accepted"]
			if present != g.Accepted || present && accepted != true {
				t.Fatal("unexpected accepted field", string(data))
			}
		}
		if !claim.Grant.Accepted || claimed.Accepted || completed.Grant.Accepted {
			t.Fatal("only a fresh claim may be accepted")
		}
		if _, e = handle(db, peer, finish, now); e == nil || len(list(peer, targetID)) > 0 {
			t.Fatal("repeated finish or retained active grant")
		}
		db.Close()
		db, err = openDB(path)
		if err != nil {
			t.Fatal(err)
		}
		if watch := run(peer, take); watch.WatchGrant != id || watch.Watch != targetID || watch.Offset != 4 || watch.WatchBoundary != finish.Fingerprint {
			t.Fatal("lost watch", watch)
		}
		pendingResult := protocol.Request{Action: "result", Chat: ownerID, Target: id}
		if _, err := grantResult(db, &pendingResult); err == nil {
			t.Fatal("pending boundary was treated as a completed answer")
		}
		done := protocol.Request{Action: "finished", Project: peer, Key: id, Text: "ready", Target: targetID, Fingerprint: protocol.Fingerprint("answer")}
		done.Offset = 3
		if _, e = handle(db, peer, done, now); e == nil {
			t.Fatal("pinned answer before finish")
		}
		done.Offset = 6
		run(peer, done)
		done.Offset = 7
		run(peer, done)
		in := run(sender, protocol.Request{Action: "inbox", Chat: ownerID}).Inbox
		if len(in) != 1 || in[0].Kind != "grant-completion" || in[0].Reply != id || in[0].From != targetID {
			t.Fatal("invalid notification", in)
		}
		read := func() error {
			_, err := p.query(db, sender, protocol.Request{Action: "result", Chat: ownerID, Target: id})
			return err
		}
		answer := protocol.View{ID: targetID, Entries: []protocol.Entry{{Role: "assistant", Text: "answer"}}}
		if e = exchange(read, "grant-result", answer); e != nil {
			t.Fatal(e)
		}
		answer.Entries[0].Text = "later answer"
		if exchange(read, "grant-result", answer) == nil {
			t.Fatal("wrong result")
		}
		if _, e = p.query(db, peer, protocol.Request{Action: "revoke", Chat: targetID, Target: ownerID}); e != nil {
			t.Fatal(e)
		}
		if read() == nil || run(sender, protocol.Request{Action: "take", Project: sender}).Message.ID != "" {
			t.Fatal("access after revocation")
		}
	})
}

func TestSharedGrantReport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.sqlite")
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
	exec := func(query string, args ...any) {
		t.Helper()
		if _, e := db.Exec(query, args...); e != nil {
			t.Fatal(e)
		}
	}
	const reader = "33333333-3333-4333-8333-333333333333"
	for id, agent := range map[string]string{ownerID: protocol.Codex, reader: protocol.Codex, targetID: protocol.Antigravity} {
		run(agent, protocol.Request{Action: "register", Chat: id, Project: agent})
	}
	exec("INSERT INTO titles VALUES(?, 'Review')", targetID)
	// Reopen a pre-grouping database with completed and pending grants.
	exec(`DROP TRIGGER revoke_grant_result; DROP TABLE grant_results;
 CREATE TABLE grant_results(grant_id TEXT PRIMARY KEY REFERENCES grants(id) ON DELETE CASCADE,
 position INTEGER NOT NULL,closed INTEGER NOT NULL,ready INTEGER NOT NULL,notice TEXT UNIQUE,fingerprint TEXT);`)
	boundary := protocol.Fingerprint("input")
	digest := protocol.Fingerprint("report")
	add := func(id, from, marker string, offset int) {
		t.Helper()
		exec(`INSERT INTO messages(id,sender,dest,body,parent,hops,created,state,ready)
 VALUES(?,?,?,'task','',1,?,'delivered',?)`, id, from, targetID, now-900, now-900)
		exec(`INSERT INTO grants VALUES(?,'review','/srv/projects/example','task','',?,'claimed')`, id, now+900)
		run(protocol.Antigravity, protocol.Request{Action: "finish", Chat: targetID, Target: id, Offset: offset, Fingerprint: marker})
	}
	add("msg-old", ownerID, boundary, 1)
	exec("UPDATE grant_results SET notice='msg-old-notice',fingerprint=? WHERE grant_id='msg-old'", digest)
	add("msg-a", ownerID, boundary, 4)
	add("msg-b", ownerID, boundary, 5)
	add("msg-c", ownerID, boundary, 6)
	add("msg-reader", reader, boundary, 4)
	add("msg-previous", ownerID, boundary, 3)
	add("msg-hidden", ownerID, protocol.Fingerprint("different input"), 4)
	add("msg-future", ownerID, boundary, 7)
	add("msg-expired", ownerID, boundary, 4)
	exec("UPDATE grant_results SET closed=? WHERE grant_id='msg-expired'", now-86400)
	reopen := func() {
		t.Helper()
		if e := db.Close(); e != nil {
			t.Fatal(e)
		}
		next, e := openDB(path)
		if e != nil {
			t.Fatal(e)
		}
		db = next
	}
	reopen()
	start := 4
	done := protocol.Request{Action: "finished", Project: protocol.Antigravity, Target: targetID, Key: "msg-b", Text: "ready", ReportStart: &start, Offset: 6, Fingerprint: digest}
	run(protocol.Antigravity, done)
	reopen()
	done.Key = "msg-a"
	run(protocol.Antigravity, done)
	inbox := func(chat string) []protocol.Message {
		return run(protocol.Codex, protocol.Request{Action: "inbox", Chat: chat}).Inbox
	}
	in := inbox(ownerID)
	if len(in) != 1 || in[0].Kind != "grant-completion" || in[0].Reply != "msg-b" || in[0].Ambiguous ||
		in[0].Text != "Готов общий отчёт по 3 поручениям в чате «Review»." ||
		!slices.Equal(in[0].GrantIDs, []string{"msg-a", "msg-b", "msg-c"}) || len(inbox(reader)) != 0 {
		t.Fatal("wrong group", in)
	}
	check := func(id, from string, position int) {
		t.Helper()
		q := protocol.Request{Action: "result", Target: id, Chat: from}
		got, e := grantResult(db, &q)
		if position < 0 {
			if e == nil {
				t.Fatal("unexpected result", id)
			}
		} else if e != nil || got != digest || q.Offset != position || q.Target != targetID {
			t.Fatal("wrong pin", id, q, e)
		}
	}
	check("msg-old", ownerID, 1)
	for _, id := range in[0].GrantIDs {
		check(id, ownerID, 6)
		check(id, reader, -1)
	}
	for _, id := range []string{"msg-previous", "msg-hidden", "msg-future", "msg-expired"} {
		check(id, ownerID, -1)
	}
	check("msg-reader", reader, -1)
	take := protocol.Request{Action: "take", Project: protocol.Codex}
	if got := run(protocol.Codex, take).Message; got.ID != in[0].ID || got.Text != in[0].Text || run(protocol.Codex, take).Message.ID != "" {
		t.Fatal("duplicate delivery", got)
	}
	// Identical text in a later turn is a different report.
	start, done.Key, done.Offset = 7, "msg-future", 7
	run(protocol.Antigravity, done)
	check("msg-future", ownerID, 7)
	if got := inbox(ownerID); len(got) != 2 || !slices.Equal(got[0].GrantIDs, []string{"msg-future"}) {
		t.Fatal(got)
	}
	for _, id := range []string{"msg-hidden", "msg-previous"} {
		done.Key, done.Text = id, "interrupted"
		run(protocol.Antigravity, done)
		check(id, ownerID, -1)
	}
	if len(inbox(ownerID)) != 4 {
		t.Fatal("interruptions grouped")
	}
	exec("INSERT INTO history_blocks VALUES(?,?)", targetID, ownerID)
	for _, id := range in[0].GrantIDs {
		check(id, ownerID, -1)
	}
	if run(protocol.Codex, take).Message.ID != "" {
		t.Fatal("queued after revoke")
	}
}
