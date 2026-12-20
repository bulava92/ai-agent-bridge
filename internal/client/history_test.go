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
	entries[1] = protocol.Entry{Role: "assistant", Text: "progress"}
	if got := visible(q, protocol.View{ID: ownerID, State: "active"}, entries); len(got.Entries) != 0 {
		t.Fatal("premature result", got)
	}
	entries = append(entries, protocol.Entry{Role: "assistant", Text: "final"})
	answer := visible(q, v, entries)
	if answer.Next != 3 || len(answer.Entries) != 1 || answer.Entries[0].Text != "final" {
		t.Fatal("wrong answer or position", answer)
	}
	entries = append(entries, protocol.Entry{Role: "user", Text: "unrelated"}, protocol.Entry{Role: "assistant", Text: "later"})
	if got := visible(q, v, entries); completionState(ownerID, got) != "interrupted" {
		t.Fatal("crossed a user input", got)
	}
	q.Action, q.Offset = "grant-result", answer.Next-1
	if got := visible(q, v, entries); len(got.Entries) != 1 || got.Entries[0].Text != "final" {
		t.Fatal("lost pinned result", got)
	}
}

func TestGrantFinalAcrossAdapters(t *testing.T) {
	q := protocol.Request{Action: "watch", Key: "msg-example"}
	base := protocol.View{ID: targetID}
	var th thread
	if err := json.Unmarshal([]byte(`{"status":{"type":"idle"},"turns":[{"status":"completed","items":[
 {"type":"agentMessage","text":"progress"},
 {"type":"agentMessage","phase":"final_answer","text":"final"}]}]}`), &th); err != nil {
		t.Fatal(err)
	}
	th.ID = targetID
	agy := `{"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","content":"progress"}`
	final := `{"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","content":"final"}`
	if got := agyHistory(strings.NewReader(agy+`{"type":"SYSTEM_MESSAGE","content":"[Message]"}`+final), q, base); got.State != "interrupted" {
		t.Fatal("crossed a bridge message", got)
	}
	mei := `{"type":"assistant","message":{"content":"progress","stop_reason":null}}`
	if got := deepseekHistory(strings.NewReader(mei), q, base); completionState(targetID, got) != "" {
		t.Fatal("partial text", got)
	}
	mei += `{"type":"assistant","message":{"content":"final","stop_reason":"end_turn"}}`
	for _, got := range []protocol.View{th.view(q), agyHistory(strings.NewReader(agy+final), q, base), deepseekHistory(strings.NewReader(mei), q, base)} {
		if completionState(targetID, got) != "ready" || got.Next != 2 || got.Entries[0].Text != "final" {
			t.Fatal("wrong final answer", got)
		}
	}
}

func TestAntigravityGrantBoundary(t *testing.T) {
	base := protocol.View{ID: targetID}
	incoming := `{"type":"SYSTEM_MESSAGE","source":"SYSTEM","content":"[Message] same text"}`
	tool := `{"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","content":"progress","tool_calls":[{}]}`
	final := `{"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","content":"final"}`
	for _, prefix := range []string{"", final} {
		before := prefix + incoming + tool
		cursor := agyHistory(strings.NewReader(before), protocol.Request{Action: "cursor"}, base)
		q := protocol.Request{Action: "watch", Key: "msg-example", Offset: cursor.Next, Fingerprint: cursor.Boundary}
		if len(q.Fingerprint) != 64 {
			t.Fatal("missing cursor boundary")
		}
		if got := agyHistory(strings.NewReader(before+tool), q, base); completionState(targetID, got) != "" {
			t.Fatal("tool step changed the boundary", got)
		}
		after := before + `{"type":"SYSTEM_MESSAGE","content":"routine status"}` + final
		if got := agyHistory(strings.NewReader(after), q, base); completionState(targetID, got) != "ready" || got.Next != cursor.Next+1 {
			t.Fatal("original input or status blocked the final answer", got)
		}
		pinned := protocol.Request{Action: "grant-result", Offset: cursor.Next}
		if got := agyHistory(strings.NewReader(after+incoming), pinned, base); len(got.Entries) != 1 || got.Entries[0].Text != "final" {
			t.Fatal("changed the visible index of a pinned answer", got)
		}
		for _, suffix := range []string{incoming, tool + incoming + final} {
			got := agyHistory(strings.NewReader(before+suffix), q, base)
			if completionState(targetID, got) != "interrupted" || len(got.Entries) != 0 {
				t.Fatalf("crossed an incoming message before the first answer: %+v", got)
			}
		}
	}
}

func TestSharedReportWindow(t *testing.T) {
	entries := []protocol.Entry{{Role: "assistant", Text: "old"}, {Role: "user", Text: "next"}, {Role: "assistant", Text: "progress"}, {Role: "assistant", Text: "report"}}
	for _, offset := range []int{2, 3} {
		v := visible(protocol.Request{Action: "watch", Key: "msg-a", Offset: offset}, protocol.View{State: "idle"}, entries)
		if v.ReportStart != 2 || v.Next != 4 || len(v.Entries) != 1 || v.Entries[0].Text != "report" {
			t.Fatal(v)
		}
	}
}
