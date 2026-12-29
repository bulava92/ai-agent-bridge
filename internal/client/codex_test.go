package client

import (
	"encoding/json"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"mandarin/internal/protocol"
)

func startFakeCodexWS(t *testing.T, onRPC func(conn int32, ws *websocket.Conn, method string, params json.RawMessage) bool) *atomic.Int32 {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "codex.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	var conns atomic.Int32
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		num := conns.Add(1)
		for {
			var req struct {
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if err := ws.ReadJSON(&req); err != nil {
				return
			}
			switch req.Method {
			case "initialize":
				_ = ws.WriteJSON(map[string]any{"id": 1, "result": map[string]any{}})
			case "initialized":
			default:
				if !onRPC(num, ws, req.Method, req.Params) {
					return
				}
			}
		}
	})}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
		wg.Wait()
	})
	t.Setenv("MANDARIN_CODEX_SOCKET", sock)
	return &conns
}

func TestCodexRunnerDoesNotBlockTasksOnDeliverOrRefresh(t *testing.T) {
	deliverStarted, refreshStarted, releaseBg := make(chan struct{}), make(chan struct{}), make(chan struct{})
	taskCompleted := make(chan string, 1)
	var takeIdx atomic.Int32

	r := newCodexRunner()
	r.call = func(q protocol.Request) (protocol.Response, error) {
		if q.Action == "complete" {
			taskCompleted <- q.Key
			return protocol.Response{}, nil
		}
		if q.Action != "take" {
			return protocol.Response{}, nil
		}
		switch takeIdx.Add(1) {
		case 1:
			return protocol.Response{Message: protocol.Message{ID: "msg-stuck", To: targetID}}, nil
		case 2:
			return protocol.Response{Refresh: []string{targetID}}, nil
		case 3:
			return protocol.Response{Task: &protocol.Request{Action: "archive", Key: "k1", Chat: ownerID, Target: targetID}}, nil
		default:
			return protocol.Response{}, nil
		}
	}
	r.deliverMsg = func(protocol.Message) error { close(deliverStarted); <-releaseBg; return nil }
	r.readTitles = func([]string) map[string]*protocol.ChatInfo {
		close(refreshStarted)
		<-releaseBg
		return map[string]*protocol.ChatInfo{targetID: {Title: "t"}}
	}
	r.execTask = func(q protocol.Request) protocol.View { return protocol.View{ID: q.Target} }

	for i := 0; i < 3; i++ {
		if worked, err := r.step(); err != nil || !worked {
			t.Fatalf("step %d: worked=%t err=%v", i+1, worked, err)
		}
	}
	<-deliverStarted
	<-refreshStarted
	select {
	case key := <-taskCompleted:
		if key != "k1" {
			t.Fatalf("unexpected task key %q", key)
		}
	case <-time.After(time.Second):
		t.Fatal("interactive task blocked behind slow deliver/refresh")
	}
	close(releaseBg)
	r.wg.Wait()
}

func TestCodexRunnerSerializesSameChatDelivery(t *testing.T) {
	firstStarted, releaseFirst := make(chan struct{}), make(chan struct{})
	var activeOnSame, takeIdx atomic.Int32
	var overlap atomic.Bool

	r := newCodexRunner()
	r.call = func(q protocol.Request) (protocol.Response, error) {
		if q.Action != "take" {
			return protocol.Response{}, nil
		}
		switch takeIdx.Add(1) {
		case 1:
			return protocol.Response{Message: protocol.Message{ID: "m1", To: targetID}}, nil
		case 2:
			return protocol.Response{Message: protocol.Message{ID: "m2", To: targetID}}, nil
		default:
			return protocol.Response{}, nil
		}
	}
	r.deliverMsg = func(m protocol.Message) error {
		if activeOnSame.Add(1) > 1 {
			overlap.Store(true)
		}
		defer activeOnSame.Add(-1)
		if m.ID == "m1" {
			close(firstStarted)
			<-releaseFirst
		}
		return nil
	}

	if _, err := r.step(); err != nil {
		t.Fatal(err)
	}
	<-firstStarted
	if _, err := r.step(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	close(releaseFirst)
	r.wg.Wait()
	if overlap.Load() {
		t.Fatal("concurrent deliveries ran for the same chat")
	}
	r.mu.Lock()
	remaining := len(r.chatGates)
	r.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("chatGates leaked %d entries", remaining)
	}
}

func TestCodexArchiveReconnectsAfterTransportFailure(t *testing.T) {
	conns := startFakeCodexWS(t, func(num int32, ws *websocket.Conn, method string, _ json.RawMessage) bool {
		if method == "thread/archive" {
			ws.Close()
			return false
		}
		if method == "thread/list" {
			if num < 2 {
				t.Error("expected fresh websocket connection for archive verification")
			}
			_ = ws.WriteJSON(map[string]any{"id": 2, "result": map[string]any{"data": []map[string]any{{"id": targetID, "name": "archived"}}}})
		}
		return true
	})
	if v := codexView(protocol.Request{Action: "archive", Chat: ownerID, Target: targetID}); v.Error != "" || v.ID != targetID {
		t.Fatalf("expected archive verification to succeed on fresh connection, got %+v", v)
	}
	if conns.Load() != 2 {
		t.Fatalf("expected 2 connections, got %d", conns.Load())
	}
}

func TestCodexArchiveOrphanedRollout(t *testing.T) {
	startFakeCodexWS(t, func(_ int32, ws *websocket.Conn, method string, _ json.RawMessage) bool {
		switch method {
		case "thread/archive":
			_ = ws.WriteJSON(map[string]any{"id": 2, "error": map[string]any{"code": -32600, "message": "no rollout found for thread id " + targetID}})
		case "thread/list":
			_ = ws.WriteJSON(map[string]any{"id": 2, "result": map[string]any{"data": []any{}}})
		}
		return true
	})
	if v := codexView(protocol.Request{Action: "archive", Chat: ownerID, Target: targetID}); v.Error != "" || v.ID != targetID {
		t.Fatalf("expected orphaned rollout archive to succeed, got %+v", v)
	}
}

func TestCodexTitlesSyncArchived(t *testing.T) {
	const orphanedID = "33333333-3333-4333-8333-333333333333"
	startFakeCodexWS(t, func(_ int32, ws *websocket.Conn, method string, params json.RawMessage) bool {
		switch method {
		case "thread/list":
			var p struct{ Archived bool }
			_ = json.Unmarshal(params, &p)
			id := ownerID
			if p.Archived {
				id = targetID
			}
			_ = ws.WriteJSON(map[string]any{"id": 2, "result": map[string]any{"data": []map[string]any{{"id": id, "name": id}}}})
		case "thread/read":
			_ = ws.WriteJSON(map[string]any{"id": 2, "result": map[string]any{"thread": map[string]any{
				"id": orphanedID, "name": "Orphaned", "path": "/home/codex/.codex/archived_sessions/rollout-" + orphanedID + ".jsonl",
			}}})
		}
		return true
	})
	got := codexTitles([]string{ownerID, targetID, orphanedID})
	if got[ownerID] == nil || got[ownerID].Archived == nil || *got[ownerID].Archived ||
		got[targetID] == nil || got[targetID].Archived == nil || !*got[targetID].Archived ||
		got[orphanedID] == nil || got[orphanedID].Archived == nil || !*got[orphanedID].Archived {
		t.Fatalf("unexpected archived flags: live=%+v arc=%+v orphan=%+v", got[ownerID], got[targetID], got[orphanedID])
	}
}
