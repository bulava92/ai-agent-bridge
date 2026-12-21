package broker

import (
	"testing"
	"time"

	"mandarin/internal/protocol"
)

func TestFileLocks(t *testing.T) {
	db, err := openDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const (
		nika = "11111111-1111-4111-8111-111111111111"
		alya = "22222222-2222-4222-8222-222222222222"
	)
	run := func(agent string, q protocol.Request, now int64) protocol.Response {
		t.Helper()
		r, e := handle(db, local(agent), q, now)
		if e != nil {
			t.Fatalf("%s: %v", q.Action, e)
		}
		return r
	}
	run(protocol.Antigravity, protocol.Request{Action: "register", Chat: nika, Project: "p1", Text: "Ника"}, 100)
	run(protocol.Codex, protocol.Request{Action: "register", Chat: alya, Project: "-", Text: "Аля"}, 100)

	// Acquire file and directory lock atomically.
	r := run(protocol.Antigravity, protocol.Request{
		Action: "lock", Chat: nika, TTL: 10, Text: "правка роутера",
		Paths: []string{"/var/www/app/a.go", "/var/www/app/pkg", "/var/www/app/a.go/"},
	}, 100)
	if len(r.Conflicts) != 0 || len(r.Locks) != 2 || r.Locks[0].Expires != 700 || r.Locks[0].Name != "Ника" {
		t.Fatalf("unexpected lock result: %+v", r)
	}

	// Self-overlap refreshes TTL and note without conflict.
	r = run(protocol.Antigravity, protocol.Request{
		Action: "lock", Chat: nika, TTL: 20, Text: "обновила",
		Paths: []string{"/var/www/app/a.go"},
	}, 200)
	if len(r.Conflicts) != 0 || len(r.Locks) != 1 || r.Locks[0].Expires != 1400 || r.Locks[0].Note != "обновила" {
		t.Fatalf("unexpected refresh result: %+v", r)
	}

	// Conflict (exact, child inside locked dir, parent covering locked file) must not grab partial locks.
	for _, paths := range [][]string{
		{"/var/www/app/free.go", "/var/www/app/a.go"},
		{"/var/www/app/pkg/sub/file.go"},
		{"/var/www/app"},
	} {
		r = run(protocol.Codex, protocol.Request{Action: "lock", Chat: alya, Paths: paths}, 200)
		if len(r.Conflicts) == 0 || len(r.Locks) != 0 {
			t.Fatalf("expected conflict for %v, got %+v", paths, r)
		}
	}
	if all := run(protocol.Codex, protocol.Request{Action: "locks", Paths: []string{"/var/www/app/free.go"}}, 200); len(all.Locks) != 0 {
		t.Fatalf("conflict should not create partial lock: %+v", all.Locks)
	}

	// Prefix filter works and does not require registration.
	filtered := run(protocol.DeepSeek, protocol.Request{Action: "locks", Paths: []string{"/var/www/app/pkg/x.go"}}, 200)
	if len(filtered.Locks) != 1 || filtered.Locks[0].Path != "/var/www/app/pkg" {
		t.Fatalf("unexpected filter result: %+v", filtered.Locks)
	}

	// Similar prefix without path boundary must not conflict.
	ok := run(protocol.Codex, protocol.Request{Action: "lock", Chat: alya, Paths: []string{"/var/www/app/pkg2/file.go"}}, 200)
	if len(ok.Conflicts) != 0 || len(ok.Locks) != 1 {
		t.Fatalf("false conflict on sibling prefix: %+v", ok)
	}

	// Cannot unlock another chat's lock; unlock without paths clears only own locks.
	run(protocol.Codex, protocol.Request{Action: "unlock", Chat: alya, Paths: []string{"/var/www/app/a.go"}}, 200)
	if left := run(protocol.Antigravity, protocol.Request{Action: "locks", Paths: []string{"/var/www/app/a.go"}}, 200); len(left.Locks) != 1 {
		t.Fatal("other chat unlocked Nika's lock")
	}
	if rem := run(protocol.Codex, protocol.Request{Action: "unlock", Chat: alya}, 200); len(rem.Locks) != 0 {
		t.Fatalf("expected empty remaining locks: %+v", rem.Locks)
	}

	// Expiry clears old locks automatically so another chat can take them.
	if err := expire(db, time.Unix(1500, 0)); err != nil {
		t.Fatal(err)
	}
	r = run(protocol.Codex, protocol.Request{Action: "lock", Chat: alya, Paths: []string{"/var/www/app/a.go"}}, 1500)
	if len(r.Conflicts) != 0 || len(r.Locks) != 1 || r.Locks[0].Owner != alya {
		t.Fatalf("expected lock after expiry: %+v", r)
	}

	// Reject relative or root paths and invalid TTL.
	for _, bad := range []protocol.Request{
		{Action: "lock", Chat: alya, Paths: []string{"relative/file.go"}},
		{Action: "lock", Chat: alya, Paths: []string{"/"}},
		{Action: "lock", Chat: alya, Paths: []string{"/var/www/app/z.go"}, TTL: 999},
	} {
		if _, e := handle(db, local(protocol.Codex), bad, 1500); e == nil {
			t.Fatalf("expected error for %+v", bad)
		}
	}
}
