package client

import (
	"encoding/json"
	"strings"
	"testing"

	"mandarin/internal/protocol"
)

const (
	ownerID  = "11111111-1111-4111-8111-111111111111"
	targetID = "22222222-2222-4222-8222-222222222222"
)

func TestVisibleContent(t *testing.T) {
	var th thread
	err := json.Unmarshal([]byte(`{"status":{"type":"idle"},"turns":[{"status":"completed","items":[
 {"type":"userMessage","content":[{"type":"text","text":"test"}]},
 {"type":"commandExecution","text":"private"},
 {"type":"reasoning","text":"private"},
 {"type":"agentMessage","phase":"commentary","text":"private"},
 {"type":"agentMessage","phase":"final_answer","text":"Привет"}]}]}`), &th)
	if err != nil {
		t.Fatal(err)
	}
	transcript := `{"type":"USER_INPUT","source":"USER_EXPLICIT","content":"<USER_REQUEST>test</USER_REQUEST><ADDITIONAL_METADATA>private"}
 {"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","content":"private","tool_calls":[{}]}
 {"type":"SYSTEM_MESSAGE","source":"SYSTEM","content":"private"}
 {"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","thinking":"private","content":"Привет"}`
	for _, get := range []func(protocol.Request) protocol.View{th.view, func(q protocol.Request) protocol.View {
		return agyHistory(strings.NewReader(transcript), q, protocol.View{})
	}} {
		v := get(protocol.Request{Action: "read"})
		if len(v.Entries) != 2 || v.Entries[0].Text != "test" || v.Entries[1].Text != "Привет" {
			t.Fatal("wrong history")
		}
		for _, q := range []protocol.Request{{Action: "result"}, {Action: "search", Text: "ИВЕ"}, {Action: "read", Offset: 1}} {
			got := get(q)
			if len(got.Entries) != 1 || got.Entries[0].Text != "Привет" {
				t.Fatal(q.Action)
			}
		}
		if len(get(protocol.Request{Action: "chat-status"}).Entries) > 0 {
			t.Fatal("status leak")
		}
	}
	page := visible(protocol.Request{Action: "read"}, protocol.View{}, make([]protocol.Entry, 50))
	if page.Next != 40 || len(page.Entries) != 40 {
		t.Fatal("pagination")
	}
}

func TestCompletionRequiresAnswer(t *testing.T) {
	q := protocol.Request{Action: "watch"}
	var th thread
	if err := json.Unmarshal([]byte(`{"status":{"type":"idle"},"turns":[{"status":"completed","items":[{"type":"agentMessage","phase":"commentary","text":"busy"}]}]}`), &th); err != nil {
		t.Fatal(err)
	}
	th.ID = targetID
	if completionState(targetID, th.view(q)) != "" {
		t.Fatal("commentary is not a result")
	}
	th.Turns[0].Items[0].Phase = "final_answer"
	th.Turns[0].Status = "inProgress"
	if completionState(targetID, th.view(q)) != "" {
		t.Fatal("active turn")
	}
	th.Turns[0].Status = "completed"
	if completionState(targetID, th.view(q)) != "ready" {
		t.Fatal("missing Codex result")
	}
	for input, want := range map[string]string{
		`{"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","content":"busy","tool_calls":[{}]}`: "",
		`{"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","content":"done"}`:                   "ready",
		`{"type":"ERROR_MESSAGE"}`: "failed",
		`{"type":`:                 "",
	} {
		v := agyHistory(strings.NewReader(input), q, protocol.View{ID: targetID})
		if got := completionState(targetID, v); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}

func TestGrantCursor(t *testing.T) {
	v := protocol.View{ID: ownerID, State: "idle"}
	entries := []protocol.Entry{{Role: "assistant", Text: "old"}}
	cursor := visible(protocol.Request{Action: "cursor"}, v, entries)
	q := protocol.Request{Action: "watch", Key: "msg-example", Offset: cursor.Next}
	if cursor.Next != 1 || completionState(ownerID, visible(q, v, entries)) != "" {
		t.Fatal("old result")
	}
	entries = append(entries, protocol.Entry{Role: "user", Text: "other"})
	if completionState(ownerID, visible(q, v, entries)) != "interrupted" {
		t.Fatal("unrelated turn")
	}
	entries[1] = protocol.Entry{Role: "assistant", Text: "new"}
	entries = append(entries, protocol.Entry{Role: "assistant", Text: "later"})
	for _, action := range []string{"watch", "grant-result"} {
		q.Action = action
		result := visible(q, v, entries)
		if len(result.Entries) != 1 || result.Entries[0].Text != "new" {
			t.Fatal(result)
		}
	}
}
