package client

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/sys/unix"

	"mandarin/internal/protocol"
)

// A failed title refresh must not cause a second turn.
func startCodexTurn(ws *websocket.Conn, id, title, text, effort string) (string, error) {
	input := []map[string]string{{"type": "text", "text": text}}
	params := map[string]any{"threadId": id, "input": input}
	if effort != "" {
		params["effort"] = effort
	}
	if err := rpc(ws, "turn/start", params, nil); err != nil {
		return "", err
	}
	if rpc(ws, "thread/name/set", map[string]string{"threadId": id, "name": title}, nil) != nil {
		return "", nil
	}
	return title, nil
}

func deliver(m protocol.Message) error {
	ws, err := connect()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ECONNREFUSED) {
			return queueMessage(m)
		}
		return err
	}
	defer ws.Close()
	steered, err := steerMessage(ws, m)
	if err != nil {
		return err
	}
	if steered {
		log.Printf("%s: turn/steer accepted", m.ID)
		return nil
	}
	return queueMessage(m)
}

func queueMessage(m protocol.Message) error {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	text := protocol.MessageBody(m.Label, m.Text)
	cmd := exec.CommandContext(ctx, os.Getenv("MANDARIN_CODEX_BIN"), "queue", "--thread", m.To, "--resume", "--message", text)
	// Successful queueing and waking a session are separate outcomes.
	var warnings strings.Builder
	cmd.Stderr = &warnings
	if err := cmd.Run(); err != nil {
		return err
	}
	if warnings.Len() > 0 {
		log.Printf("%s: queue accepted with a warning, wake not confirmed", m.ID)
	}
	return nil
}

func CodexWorker() {
	go discover()
	for {
		r, err := Call(protocol.Request{Action: "take", Project: "-"})
		switch {
		case err != nil:
			log.Print(err)
			time.Sleep(10 * time.Second)
		case r.Message.ID == "":
			time.Sleep(2 * time.Second)
		default:
			op := "ack"
			if e := deliver(r.Message); e != nil {
				log.Printf("codex delivery %s: %v", r.Message.ID, e)
				op = "fail"
			}
			if _, e := Call(protocol.Request{Action: op, Target: r.Message.ID}); e != nil {
				log.Print(e)
			} else {
				log.Print(op, " ", r.Message.ID)
			}
		}
	}
}

type thread struct {
	ID, Name, Cwd string
	Status   struct{ Type string }
	Turns    []struct {
		Status string
		Items  []struct {
			Type, Phase, Text string
			Content           json.RawMessage
		}
	}
}

func (t thread) view(q protocol.Request) protocol.View {
	v := protocol.View{ID: t.ID, Title: t.Name, State: t.Status.Type}
	var entries []protocol.Entry
	for _, turn := range t.Turns {
		for _, item := range turn.Items {
			switch item.Type {
			case "userMessage":
				var parts []struct{ Type, Text string }
				if json.Unmarshal(item.Content, &parts) != nil {
					continue
				}
				for _, part := range parts {
					if part.Type == "text" {
						entries = append(entries, protocol.Entry{"user", part.Text})
					}
				}
			case "agentMessage":
				if item.Text != "" && (item.Phase == "" || item.Phase == "final_answer") {
					entries = append(entries, protocol.Entry{"assistant", item.Text})
				}
			}
		}
	}
	if n := len(t.Turns); n > 0 {
		switch last := t.Turns[n-1].Status; last {
		case "failed", "interrupted":
			v.State = last
		case "inProgress":
			v.State = "active"
		case "completed":
			if v.State == "notLoaded" {
				v.State = "idle"
			}
		}
	}
	if q.Action == "watch" && v.State == "idle" && (len(t.Turns) == 0 || t.Turns[len(t.Turns)-1].Status != "completed") {
		return protocol.View{}
	}
	return visible(q, v, entries)
}

func codexView(q protocol.Request) protocol.View {
	ws, err := connect()
	if err != nil {
		return protocol.View{Error: "Codex unavailable"}
	}
	defer ws.Close()
	var out struct{ Thread thread }
	if q.Action == "check-model" {
		if !codexModelAvailable(ws, q.Model, q.Effort) {
			return protocol.View{Error: "Codex model or effort unavailable"}
		}
		return protocol.View{Model: q.Model, Effort: q.Effort}
	}
	if q.Action == "create" {
		cwd := os.Getenv("MANDARIN_WORKSPACE")
		if q.Target != "" {
			var ref struct{ Thread thread }
			if rpc(ws, "thread/read", map[string]any{"threadId": q.Target, "includeTurns": false}, &ref) == nil && ref.Thread.Cwd != "" {
				cwd = ref.Thread.Cwd
			}
		}
		params := map[string]any{"cwd": cwd, "ephemeral": false}
		if q.Model != "" {
			params["model"] = q.Model
		}
		if rpc(ws, "thread/start", params, &out) != nil || !protocol.UUID.MatchString(out.Thread.ID) {
			return protocol.View{Error: "thread/start failed"}
		}
		id := out.Thread.ID
		v := protocol.View{ID: id, State: "active"}
		if v.Title, err = startCodexTurn(ws, id, q.Title, q.Text, q.Effort); err != nil {
			v.State = "turn_failed"
		}
		return v
	}
	// Avoid fetching a busy thread's entire history on each completion check.
	if q.Action == "archive" || q.Action == "restore" {
		wantArchived := q.Action == "archive"
		method := "thread/archive"
		if !wantArchived {
			method = "thread/unarchive"
		}
		if err := rpc(ws, method, map[string]any{"threadId": q.Target}, nil); err != nil {
			var chk struct{ Data []threadSummary }
			params := map[string]any{"includedThreadIds": []string{q.Target}, "archived": wantArchived, "modelProviders": []string{}, "limit": 1}
			if rpc(ws, "thread/list", params, &chk) != nil || len(chk.Data) == 0 {
				return protocol.View{Error: method + " failed"}
			}
		}
		return protocol.View{ID: q.Target}
	}
	if q.Action == "watch" {
		var meta struct{ Thread thread }
		if rpc(ws, "thread/read", map[string]any{"threadId": q.Target, "includeTurns": false}, &meta) != nil || meta.Thread.Status.Type == "active" {
			return protocol.View{}
		}
	}
	if rpc(ws, "thread/read", map[string]any{"threadId": q.Target, "includeTurns": q.Action != "chat-status"}, &out) != nil {
		return protocol.View{Error: "thread/read failed"}
	}
	return out.Thread.view(q)
}

type threadSummary struct {
	ID, Name, ParentThreadID string
	UpdatedAt                int64
	Source                   json.RawMessage
}

func (t threadSummary) info() *protocol.ChatInfo {
	var src struct{ SubAgent json.RawMessage }
	if len(t.Source) > 0 && t.Source[0] == '{' {
		json.Unmarshal(t.Source, &src)
	}
	return &protocol.ChatInfo{Title: t.Name, UpdatedAt: t.UpdatedAt, Subagent: t.ParentThreadID != "" || src.SubAgent != nil}
}

func codexTitles(ids []string) map[string]*protocol.ChatInfo {
	ws, err := connect()
	if err != nil {
		return nil
	}
	defer ws.Close()
	titles := make(map[string]*protocol.ChatInfo)
	for len(ids) > 0 {
		n := min(len(ids), 100)
		for _, archived := range []bool{false, true} {
			var out struct {
				Data       []threadSummary
				NextCursor *string
			}
			params := map[string]any{"includedThreadIds": ids[:n], "archived": archived, "modelProviders": []string{}, "limit": 100,
				"sourceKinds": []string{"cli", "vscode", "exec", "appServer", "subAgent", "subAgentReview", "subAgentCompact", "subAgentThreadSpawn", "subAgentOther", "unknown"}}
			if rpc(ws, "thread/list", params, &out) != nil || out.NextCursor != nil || out.Data == nil {
				return titles
			}
			for _, t := range out.Data {
				titles[t.ID] = t.info()
			}
		}
		// Unindexed sessions can still be open. Only count an explicit negative
		// response after checking both the live and native archive indexes.
		for _, id := range ids[:n] {
			if _, ok := titles[id]; ok {
				continue
			}
			var out struct{ Thread threadSummary }
			err := rpc(ws, "thread/read", map[string]any{"threadId": id, "includeTurns": false}, &out)
			if err == errNotLoaded {
				titles[id] = nil
			} else if err == nil && out.Thread.ID == id {
				titles[id] = out.Thread.info()
			}
		}
		ids = ids[n:]
	}
	return titles
}
