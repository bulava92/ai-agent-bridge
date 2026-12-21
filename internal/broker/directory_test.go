package broker

import (
	"testing"

	"mandarin/internal/protocol"
)

func TestDirectoryOrder(t *testing.T) {
	const child = "33333333-3333-4333-8333-333333333333"
	const blank = "44444444-4444-4444-8444-444444444444"
	db, err := openDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	callBroker := func(agent string, q protocol.Request) protocol.Response {
		t.Helper()
		r, e := handle(db, local(agent), q, 1000)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	for _, id := range []string{ownerID, targetID, child, blank} {
		callBroker(protocol.Codex, protocol.Request{Action: "register", Project: "-", Chat: id})
	}
	callBroker(protocol.Codex, protocol.Request{Action: "archive", Chat: ownerID, Target: child})
	callBroker(protocol.Antigravity, protocol.Request{Action: "titles", Project: "-", Titles: map[string]*protocol.ChatInfo{targetID: {Subagent: true}}})
	callBroker(protocol.Codex, protocol.Request{Action: "titles", Project: "-", Titles: map[string]*protocol.ChatInfo{
		ownerID: {Title: "Older", UpdatedAt: 10}, targetID: {Title: "Recent", UpdatedAt: 20}, child: {Title: "Review", Subagent: true}, blank: {UpdatedAt: 30},
	}})
	callBroker(protocol.Codex, protocol.Request{Action: "register", Project: "-", Chat: ownerID, Text: "Label"})
	callBroker(protocol.Codex, protocol.Request{Action: "register", Project: "-", Chat: child, Text: "Hidden"})
	chats := callBroker(protocol.Antigravity, protocol.Request{Action: "list"}).Chats
	if len(chats) != 3 || chats[0].ID != targetID || chats[1].ID != ownerID || chats[2].ID != blank {
		t.Fatal(chats)
	}
	if len(callBroker(protocol.Antigravity, protocol.Request{Action: "list", Archived: true}).Chats) != 0 {
		t.Fatal("archived subagent visible")
	}
	if _, err := handle(db, local(protocol.Codex), protocol.Request{Action: "restore", Chat: ownerID, Target: child}, 1000); err == nil {
		t.Fatal("restored a subagent")
	}
}
