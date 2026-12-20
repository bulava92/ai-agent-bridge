package client

import (
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/gorilla/websocket"

	"mandarin/internal/protocol"
)

func TestLoadedThread(t *testing.T) {
	id := os.Getenv("CODEX_THREAD_ID")
	if os.Getenv("MANDARIN_CHECK_CODEX") != "yes" || id == "" {
		t.Skip("requires a local Codex session")
	}
	ids, err := loadedIDs()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(ids, id) {
		t.Fatalf("current thread absent from %d loaded threads", len(ids))
	}
	t.Logf("Current thread found among %d loaded threads", len(ids))
}

func TestSteerDelivery(t *testing.T) {
	for _, state := range []string{"idle", "notLoaded", "active", "completed", "changed"} {
		t.Run(state, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ws, e := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if e != nil {
					t.Error(e)
					return
				}
				defer ws.Close()
				status := "active"
				if state == "idle" || state == "notLoaded" {
					status = state
				}
				for _, want := range []string{"thread/read", "thread/turns/list", "turn/steer"} {
					var req struct {
						Method string
						Params struct {
							ThreadID, ExpectedTurnID, ItemsView string
							Input                               []struct{ Text string }
						}
					}
					if err := ws.ReadJSON(&req); err != nil {
						t.Error(err)
						return
					}
					if req.Method != want || req.Params.ThreadID != "target" {
						t.Error("wrong destination")
						return
					}
					reply := map[string]any{"id": 2}
					switch want {
					case "thread/read":
						reply["result"] = map[string]any{"thread": map[string]any{"status": map[string]string{"type": status}}}
					case "thread/turns/list":
						if req.Params.ItemsView != "notLoaded" {
							t.Error("unnecessary history")
						}
						turn := "inProgress"
						if state == "completed" {
							turn = state
						}
						reply["result"] = map[string]any{"data": []map[string]string{{"id": "current", "status": turn}}}
					case "turn/steer":
						if req.Params.ExpectedTurnID != "current" || len(req.Params.Input) != 1 || !strings.HasPrefix(req.Params.Input[0].Text, "🍊 от Antigravity\nПривет") {
							t.Error("wrong turn or message")
						}
						if state == "changed" {
							reply["error"] = map[string]any{"code": -32600, "message": "turn changed"}
						} else {
							reply["result"] = map[string]string{"turnId": "current"}
						}
					}
					if err := ws.WriteJSON(reply); err != nil {
						t.Error(err)
						return
					}
					if status != "active" || state == "completed" && want == "thread/turns/list" {
						return
					}
				}
			}))
			defer server.Close()
			ws, _, e := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if e != nil {
				t.Fatal(e)
			}
			defer ws.Close()
			steered, err := steerMessage(ws, protocol.Message{To: "target", Label: protocol.MessageLabel(protocol.Antigravity, ""), Text: "Привет"})
			if steered != (state == "active") || (err != nil) != (state == "completed" || state == "changed") {
				t.Fatal(state, steered, err)
			}
		})
	}
}
