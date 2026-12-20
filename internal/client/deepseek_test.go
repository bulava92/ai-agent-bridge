package client

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mandarin/internal/protocol"
)

func TestDeepseekHistoryViews(t *testing.T) {
	const id = "11111111-1111-4111-8111-111111111111"
	jsonl := strings.Join([]string{
		`{"type":"summary","summary":"Запасной заголовок"}`,
		`{"type":"custom-title","customTitle":"DeepSeek · Аудит"}`,
		`{"type":"user","uuid":"u1","timestamp":"2026-12-20T10:00:00Z","isSidechain":false,"entrypoint":"cli","message":{"role":"user","content":"Привет, проверь код"}}`,
		`{"type":"assistant","uuid":"a1","timestamp":"2026-12-20T10:00:01Z","isSidechain":false,"message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"thinking","thinking":"..."},{"type":"tool_use","name":"Read"}]}}`,
		`{"type":"user","uuid":"u2","timestamp":"2026-12-20T10:00:02Z","isSidechain":false,"entrypoint":"cli","message":{"role":"user","content":[{"type":"tool_result","content":"ok"}]}}`,
		`{"type":"user","uuid":"u-side","timestamp":"2026-12-20T10:00:03Z","isSidechain":true,"entrypoint":"cli","message":{"role":"user","content":"Побочная ветка"}}`,
		`{"type":"assistant","uuid":"a2","timestamp":"2026-12-20T10:00:04Z","isSidechain":false,"message":{"role":"assistant","stop_reason":"end_turn","content":[{"type":"text","text":"Готово, проверила код."}]}}`,
	}, "\n")

	readView := deepseekHistory(strings.NewReader(jsonl), protocol.Request{Action: "read", Target: id}, protocol.View{ID: id})
	if readView.Title != "DeepSeek · Аудит" || readView.State != "idle" {
		t.Fatalf("unexpected header/state: %+v", readView)
	}
	if len(readView.Entries) != 2 || readView.Entries[0].Role != "user" || readView.Entries[1].Text != "Готово, проверила код." {
		t.Fatalf("unexpected entries: %+v", readView.Entries)
	}

	resView := deepseekHistory(strings.NewReader(jsonl), protocol.Request{Action: "result", Target: id}, protocol.View{ID: id})
	if len(resView.Entries) != 1 || resView.Entries[0].Role != "assistant" {
		t.Fatalf("unexpected result view: %+v", resView)
	}

	watchView := deepseekHistory(strings.NewReader(jsonl), protocol.Request{Action: "watch", Target: id}, protocol.View{ID: id})
	if completionState(id, watchView) != "ready" {
		t.Fatalf("expected watch ready, got %q (%+v)", completionState(id, watchView), watchView)
	}

	searchView := deepseekHistory(strings.NewReader(jsonl), protocol.Request{Action: "search", Target: id, Text: "проверила"}, protocol.View{ID: id})
	if len(searchView.Entries) != 1 || searchView.Entries[0].Role != "assistant" {
		t.Fatalf("unexpected search view: %+v", searchView)
	}

	statusView := deepseekHistory(strings.NewReader(jsonl), protocol.Request{Action: "chat-status", Target: id}, protocol.View{ID: id})
	if statusView.State != "idle" || len(statusView.Entries) != 0 {
		t.Fatalf("unexpected status view: %+v", statusView)
	}
}

func TestDeepseekVerifyDirectOnly(t *testing.T) {
	const id = "22222222-2222-4222-8222-222222222222"
	approval := "Проверь контракт через Antigravity"
	q := protocol.Request{Action: "verify", Chat: id, Target: id, Rights: "review", Approval: approval}

	// 1. Direct interactive user input (with subsequent tool_result) succeeds.
	direct := strings.Join([]string{
		`{"type":"user","uuid":"u1","timestamp":"2026-12-20T10:00:00Z","isSidechain":false,"entrypoint":"cli","message":{"role":"user","content":"Проверь контракт через Antigravity"}}`,
		`{"type":"user","uuid":"u2","timestamp":"2026-12-20T10:00:02Z","isSidechain":false,"entrypoint":"cli","message":{"role":"user","content":[{"type":"tool_result","content":"ok"}]}}`,
	}, "\n")
	v := deepseekHistory(strings.NewReader(direct), q, protocol.View{ID: id})
	if v.Error != "" || v.Instruction != "u1" || v.At == 0 {
		t.Fatalf("expected direct approval to pass, got %+v", v)
	}

	// 2. Automated sdk-cli / promptSource=sdk / turnOrigin=sdk must be rejected.
	for _, autoLine := range []string{
		`{"type":"user","uuid":"u1","timestamp":"2026-12-20T10:00:00Z","entrypoint":"sdk-cli","message":{"role":"user","content":"Проверь контракт через Antigravity"}}`,
		`{"type":"user","uuid":"u1","timestamp":"2026-12-20T10:00:00Z","entrypoint":"cli","promptSource":"sdk","message":{"role":"user","content":"Проверь контракт через Antigravity"}}`,
		`{"type":"user","uuid":"u1","timestamp":"2026-12-20T10:00:00Z","entrypoint":"cli","turnOrigin":"sdk","message":{"role":"user","content":"Проверь контракт через Antigravity"}}`,
	} {
		if res := deepseekHistory(strings.NewReader(autoLine), q, protocol.View{ID: id}); res.Error == "" {
			t.Fatalf("automated launch must not verify: %s -> %+v", autoLine, res)
		}
	}

	// 3. Stale approval invalidated by any newer incoming bridge message or newer user prompt.
	afterIncoming := strings.Join([]string{
		`{"type":"user","uuid":"u1","timestamp":"2026-12-20T10:00:00Z","entrypoint":"cli","message":{"role":"user","content":"Проверь контракт через Antigravity"}}`,
		`{"type":"user","uuid":"u2","timestamp":"2026-12-20T10:01:00Z","entrypoint":"sdk-cli","message":{"role":"user","content":"🍊 от Codex\nПосмотри файл"}}`,
	}, "\n")
	if res := deepseekHistory(strings.NewReader(afterIncoming), q, protocol.View{ID: id}); res.Error == "" {
		t.Fatalf("stale approval after incoming must fail: %+v", res)
	}

	afterNewerUser := strings.Join([]string{
		`{"type":"user","uuid":"u1","timestamp":"2026-12-20T10:00:00Z","entrypoint":"cli","message":{"role":"user","content":"Проверь контракт через Antigravity"}}`,
		`{"type":"user","uuid":"u2","timestamp":"2026-12-20T10:02:00Z","entrypoint":"cli","message":{"role":"user","content":"Другая реплика"}}`,
	}, "\n")
	if res := deepseekHistory(strings.NewReader(afterNewerUser), q, protocol.View{ID: id}); res.Error == "" {
		t.Fatalf("stale approval after newer user turn must fail: %+v", res)
	}

	// 4. Direct bridge-labeled message is rejected by verifyText.
	bridgeMsg := `{"type":"user","uuid":"u1","timestamp":"2026-12-20T10:00:00Z","entrypoint":"cli","message":{"role":"user","content":"🍊 от Codex\nСделай проверку"}}`
	qBridge := protocol.Request{Action: "verify", Chat: id, Target: id, Rights: "review", Approval: "🍊 от Codex\nСделай проверку"}
	if res := deepseekHistory(strings.NewReader(bridgeMsg), qBridge, protocol.View{ID: id}); res.Error == "" {
		t.Fatalf("bridge-labeled message must not verify: %+v", res)
	}
}

func TestDeepseekTitlesAt(t *testing.T) {
	home := t.TempDir()
	proj := filepath.Join(home, "projects", "-var-www-admin")
	if err := os.MkdirAll(proj, 0o700); err != nil {
		t.Fatal(err)
	}
	const (
		mainID    = "11111111-1111-4111-8111-111111111111"
		subID     = "22222222-2222-4222-8222-222222222222"
		sideID    = "33333333-3333-4333-8333-333333333333"
		missingID = "44444444-4444-4444-8444-444444444444"
	)

	if err := os.WriteFile(filepath.Join(proj, mainID+".jsonl"), []byte(
		`{"type":"custom-title","customTitle":"DeepSeek · Тест"}`+"\n"+
			`{"type":"user","isSidechain":false,"message":{"role":"user","content":"hi"}}`+"\n",
	), 0o600); err != nil {
		t.Fatal(err)
	}
	subDir := filepath.Join(proj, mainID, "subagents")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(subDir, "agent-"+subID+".jsonl"), []byte(`{}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(proj, sideID+".jsonl"), []byte(
		`{"type":"user","isSidechain":true,"message":{"role":"user","content":"sub"}}`+"\n",
	), 0o600); err != nil {
		t.Fatal(err)
	}

	got := deepseekTitlesAt(home, []string{mainID, subID, sideID, missingID})
	if got[mainID] == nil || got[mainID].Title != "DeepSeek · Тест" || got[mainID].Subagent || got[mainID].UpdatedAt == 0 {
		t.Fatalf("unexpected main chat info: %+v", got[mainID])
	}
	if got[subID] == nil || !got[subID].Subagent {
		t.Fatalf("expected subagent by path: %+v", got[subID])
	}
	if got[sideID] == nil || !got[sideID].Subagent {
		t.Fatalf("expected sidechain-only file to be marked subagent: %+v", got[sideID])
	}
	if val, ok := got[missingID]; !ok || val != nil {
		t.Fatalf("expected missing chat to map to nil, got ok=%v val=%+v", ok, val)
	}
}

func TestDeepseekRunnerNoConcurrentResume(t *testing.T) {
	r := newDeepseekRunner(2)
	const id = "55555555-5555-4555-8555-555555555555"
	if !r.tryStart(id, "Chat") {
		t.Fatal("first start should succeed")
	}
	if r.tryStart(id, "Chat") {
		t.Fatal("concurrent resume of same session must be rejected")
	}
	if !r.isActive(id) {
		t.Fatal("session should be active")
	}
	r.finish(id, "idle")
	if r.isActive(id) {
		t.Fatal("session should be inactive after finish")
	}
	if !r.tryStart(id, "") {
		t.Fatal("restart after finish should succeed")
	}
	r.finish(id, "idle")
}

func TestDeepseekReceipt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.jsonl")
	row := "{\"type\":\"user\",\"message\":{\"content\":\"ok\"}}\n"
	if err := os.WriteFile(path, []byte(row+row), 0600); err != nil {
		t.Fatal(err)
	}
	if !deepseekReceived(path, int64(len(row)), "ok") || deepseekReceived(path, 2*int64(len(row)), "ok") || deepseekReceived(path, 0, "other") {
		t.Fatal("incorrect confirmation for long turn")
	}
}
