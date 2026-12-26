package broker

import (
	"path/filepath"
	"testing"
	"time"

	"mandarin/internal/protocol"
)

func TestPruneAndResetDB(t *testing.T) {
	db, err := openDB(filepath.Join(t.TempDir(), "bridge.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	now := time.Now().Unix()
	old := now - 8*86400
	for _, reg := range []struct {
		agent, id string
	}{{protocol.Codex, ownerID}, {protocol.Antigravity, targetID}} {
		if _, err := handle(db, local(reg.agent), protocol.Request{Action: "register", Chat: reg.id, Project: reg.agent}, now); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec("INSERT INTO messages(id,sender,dest,body,parent,hops,created,state,ready,tries) VALUES(?,?,?,?,?,0,?,?,?,0)", "msg-old", ownerID, targetID, "old", "", old, "delivered", old); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO messages(id,sender,dest,body,parent,hops,created,state,ready,tries) VALUES(?,?,?,?,?,0,?,?,?,0)", "msg-new", ownerID, targetID, "new", "", now, "delivered", now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO file_locks(path,owner,agent,node,note,created,expires) VALUES(?,?,?,?,?,?,?)", "/tmp/a", ownerID, protocol.Codex, "", "", old, now-1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO history_blocks(owner,reader) VALUES(?,?)", ownerID, targetID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO creations(sender,created,child) VALUES(?,?,?)", ownerID, now, targetID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO completions(child,title,ready) VALUES(?,?,?)", targetID, "T", now); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO chat_models(chat_id,model) VALUES(?,?)", targetID, "example-model"); err != nil {
		t.Fatal(err)
	}

	if err := pruneDB(db, time.Unix(now, 0)); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM messages").Scan(&count); err != nil || count != 1 {
		t.Fatalf("expected 1 message after prune, got %d (err=%v)", count, err)
	}
	if err := db.QueryRow("SELECT count(*) FROM file_locks").Scan(&count); err != nil || count != 0 {
		t.Fatalf("expected 0 locks after prune, got %d (err=%v)", count, err)
	}

	if err := resetDB(db); err != nil {
		t.Fatal(err)
	}
	for _, table := range resetTables {
		if err := db.QueryRow("SELECT count(*) FROM " + table).Scan(&count); err != nil || count != 0 {
			t.Fatalf("expected %s to be empty after reset, got %d (err=%v)", table, count, err)
		}
	}
}
