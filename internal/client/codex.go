package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/sys/unix"

	"mandarin/internal/protocol"
)

const (
	codexSlowRPCTimeout = 20 * time.Second
	codexListRPCTimeout = 15 * time.Second
)

var codexSourceKinds = []string{"cli", "vscode", "exec", "appServer", "subAgent", "subAgentReview", "subAgentCompact", "subAgentThreadSpawn", "subAgentOther", "unknown"}

// A failed title refresh must not cause a second turn.
func startCodexTurn(ws *websocket.Conn, id, title, text, effort string) (string, error) {
	input := []map[string]string{{"type": "text", "text": text}}
	params := map[string]any{"threadId": id, "input": input}
	if effort != "" {
		params["effort"] = effort
	}
	if err := rpcTimeout(ws, codexSlowRPCTimeout, "turn/start", params, nil); err != nil {
		log.Printf("codex turn/start %s: %v", id, err)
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
	steered, err := steerMessage(ws, m)
	ws.Close()
	if err != nil {
		return err
	}
	if steered {
		log.Printf("%s: turn/steer accepted", m.ID)
		return nil
	}
	return queueMessage(m)
}

func compactStderr(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 240 {
		return s[:240] + "…"
	}
	return s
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
		if detail := compactStderr(warnings.String()); detail != "" {
			return fmt.Errorf("%w: %s", err, detail)
		}
		return err
	}
	if warnings.Len() > 0 {
		log.Printf("%s: queue accepted with a warning, wake not confirmed", m.ID)
	}
	return nil
}

type chatGate struct {
	ch   chan struct{}
	refs int
}

type codexRunner struct {
	call        func(protocol.Request) (protocol.Response, error)
	execTask    func(protocol.Request) protocol.View
	deliverMsg  func(protocol.Message) error
	readTitles  func([]string) map[string]*protocol.ChatInfo
	taskSem     chan struct{}
	deliverSem  chan struct{}
	watchSem    chan struct{}
	refreshBusy atomic.Bool
	mu          sync.Mutex
	chatGates   map[string]*chatGate
	wg          sync.WaitGroup
}

func newCodexRunner() *codexRunner {
	return &codexRunner{
		call:       Exchange,
		execTask:   execute,
		deliverMsg: deliver,
		readTitles: codexTitles,
		taskSem:    make(chan struct{}, 8),
		deliverSem: make(chan struct{}, 4),
		watchSem:   make(chan struct{}, 2),
		chatGates:  make(map[string]*chatGate),
	}
}

func (r *codexRunner) lockChat(id string) func() {
	r.mu.Lock()
	g := r.chatGates[id]
	if g == nil {
		g = &chatGate{ch: make(chan struct{}, 1)}
		r.chatGates[id] = g
	}
	g.refs++
	r.mu.Unlock()
	g.ch <- struct{}{}
	return func() {
		<-g.ch
		r.mu.Lock()
		g.refs--
		if g.refs == 0 {
			delete(r.chatGates, id)
		}
		r.mu.Unlock()
	}
}

func (r *codexRunner) step() (bool, error) {
	resp, err := r.call(protocol.Request{Action: "take", Project: "-"})
	if err != nil {
		return false, err
	}
	if resp.Error != "" {
		return false, errors.New(resp.Error)
	}
	if resp.Task != nil {
		task := *resp.Task
		r.wg.Add(1)
		go func() {
			defer r.wg.Done()
			r.taskSem <- struct{}{}
			defer func() { <-r.taskSem }()
			v := r.execTask(task)
			if res, e := r.call(protocol.Request{Action: "complete", Key: task.Key, Project: "-", View: &v}); e != nil {
				log.Printf("codex complete %s: %v", task.Action, e)
			} else if res.Error != "" {
				log.Printf("codex complete %s: %s", task.Action, res.Error)
			}
		}()
		return true, nil
	}
	if resp.Message.ID != "" {
		msg := resp.Message
		r.wg.Add(1)
		go func() {
			defer r.wg.Done()
			unlock := r.lockChat(msg.To)
			defer unlock()
			r.deliverSem <- struct{}{}
			defer func() { <-r.deliverSem }()
			op := "ack"
			if e := r.deliverMsg(msg); e != nil {
				log.Printf("codex delivery %s: %v", msg.ID, e)
				op = "fail"
			}
			if res, e := r.call(protocol.Request{Action: op, Target: msg.ID}); e != nil {
				log.Printf("codex %s %s: %v", op, msg.ID, e)
			} else if res.Error != "" {
				log.Printf("codex %s %s: %s", op, msg.ID, res.Error)
			} else {
				log.Print(op, " ", msg.ID)
			}
		}()
		return true, nil
	}
	worked := false
	if resp.Watch != "" {
		watchID := resp.Watch
		select {
		case r.watchSem <- struct{}{}:
			r.wg.Add(1)
			go func() {
				defer r.wg.Done()
				defer func() { <-r.watchSem }()
				v := r.execTask(protocol.Request{Action: "watch", Chat: watchID, Target: watchID})
				if state := completionState(watchID, v); state != "" {
					if res, e := r.call(protocol.Request{Action: "finished", Project: "-", Target: watchID, Text: state}); e != nil {
						log.Printf("codex finished %s: %v", watchID, e)
					} else if res.Error != "" {
						log.Printf("codex finished %s: %s", watchID, res.Error)
					}
				}
			}()
		default:
		}
		worked = true
	}
	if len(resp.Refresh) > 0 {
		ids := resp.Refresh
		if r.refreshBusy.CompareAndSwap(false, true) {
			r.wg.Add(1)
			go func() {
				defer r.wg.Done()
				defer r.refreshBusy.Store(false)
				if titles := r.readTitles(ids); len(titles) > 0 {
					if res, e := r.call(protocol.Request{Action: "titles", Project: "-", Titles: titles}); e != nil {
						log.Printf("codex titles: %v", e)
					} else if res.Error != "" {
						log.Printf("codex titles: %s", res.Error)
					}
				}
			}()
		}
		worked = true
	}
	return worked, nil
}

func CodexWorker() {
	go discover()
	r := newCodexRunner()
	for {
		worked, err := r.step()
		switch {
		case err != nil:
			log.Print(err)
			time.Sleep(5 * time.Second)
		case !worked:
			time.Sleep(pollInterval)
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
		if err := rpcTimeout(ws, codexSlowRPCTimeout, "thread/start", params, &out); err != nil || !protocol.UUID.MatchString(out.Thread.ID) {
			if err != nil {
				log.Printf("codex thread/start: %v", err)
			}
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
		if err := rpcTimeout(ws, codexSlowRPCTimeout, method, map[string]any{"threadId": q.Target}, nil); err != nil {
			log.Printf("codex %s %s: %v", method, q.Target, err)
			chkWS := ws
			if !isRPCError(err) {
				ws.Close()
				chkWS, err = connect()
				if err != nil {
					return protocol.View{Error: method + " failed"}
				}
				defer chkWS.Close()
			}
			var chk struct{ Data []threadSummary }
			params := map[string]any{"includedThreadIds": []string{q.Target}, "archived": wantArchived, "modelProviders": []string{}, "sourceKinds": codexSourceKinds, "limit": 1}
			chkErr := rpcTimeout(chkWS, 10*time.Second, "thread/list", params, &chk)
			if chkErr != nil || len(chk.Data) == 0 {
				if chkErr != nil {
					log.Printf("codex %s verify %s: %v", method, q.Target, chkErr)
					return protocol.View{Error: method + " failed"}
				}
				// An archived thread whose rollout file was already purged from disk
				// returns "no rollout found" and is absent from both thread/list views.
				if !wantArchived || !strings.Contains(err.Error(), "no rollout found") {
					return protocol.View{Error: method + " failed"}
				}
				var live struct{ Data []threadSummary }
				liveParams := map[string]any{"includedThreadIds": []string{q.Target}, "archived": false, "modelProviders": []string{}, "sourceKinds": codexSourceKinds, "limit": 1}
				if liveErr := rpcTimeout(chkWS, 10*time.Second, "thread/list", liveParams, &live); liveErr != nil || len(live.Data) > 0 {
					return protocol.View{Error: method + " failed"}
				}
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
	readTimeout := 8 * time.Second
	if q.Action != "chat-status" {
		readTimeout = codexSlowRPCTimeout
	}
	if err := rpcTimeout(ws, readTimeout, "thread/read", map[string]any{"threadId": q.Target, "includeTurns": q.Action != "chat-status"}, &out); err != nil {
		log.Printf("codex thread/read %s (%s): %v", q.Target, q.Action, err)
		return protocol.View{Error: "thread/read failed"}
	}
	return out.Thread.view(q)
}

type threadSummary struct {
	ID, Name, ParentThreadID, Path string
	UpdatedAt                      int64
	Source                         json.RawMessage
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
			params := map[string]any{"includedThreadIds": ids[:n], "archived": archived, "modelProviders": []string{}, "limit": 100, "sourceKinds": codexSourceKinds}
			if rpcTimeout(ws, codexListRPCTimeout, "thread/list", params, &out) != nil || out.NextCursor != nil || out.Data == nil {
				return titles
			}
			for _, t := range out.Data {
				info := t.info()
				arc := archived
				info.Archived = &arc
				titles[t.ID] = info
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
				info := out.Thread.info()
				if strings.Contains(filepath.ToSlash(out.Thread.Path), "/archived_sessions/") {
					arc := true
					info.Archived = &arc
				}
				titles[id] = info
			} else if err != nil && !isRPCError(err) {
				return titles
			}
		}
		ids = ids[n:]
	}
	return titles
}
