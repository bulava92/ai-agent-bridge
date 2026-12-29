package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gorilla/websocket"

	"mandarin/internal/protocol"
)

func connect() (*websocket.Conn, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	path := protocol.Setting("MANDARIN_CODEX_SOCKET", filepath.Join(home, ".codex", "app-server-control", "app-server-control.sock"))
	d := websocket.Dialer{HandshakeTimeout: 3 * time.Second, NetDialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}
	ws, _, err := d.Dial("ws://localhost/", nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			ws.Close()
		}
	}()
	ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	ws.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err = ws.WriteJSON(map[string]any{"id": 1, "method": "initialize", "params": map[string]any{"clientInfo": map[string]string{"name": "mandarin", "version": "1"}}}); err != nil {
		return nil, err
	}
	var init struct {
		ID    int
		Error any
	}
	if err = ws.ReadJSON(&init); err != nil {
		return nil, err
	}
	if init.ID != 1 || init.Error != nil {
		err = fmt.Errorf("app-server initialization failed")
		return nil, err
	}
	if err = ws.WriteJSON(map[string]any{"method": "initialized"}); err != nil {
		return nil, err
	}
	return ws, nil
}

var errNotLoaded = errors.New("thread not loaded")

type rpcError struct {
	method  string
	code    int
	message string
}

func (e *rpcError) Error() string {
	if e.message != "" {
		return fmt.Sprintf("%s failed (%d: %s)", e.method, e.code, e.message)
	}
	return fmt.Sprintf("%s failed", e.method)
}

func isRPCError(err error) bool {
	if errors.Is(err, errNotLoaded) {
		return true
	}
	var re *rpcError
	return errors.As(err, &re)
}

func rpc(ws *websocket.Conn, method string, params, out any) error {
	return rpcTimeout(ws, 8*time.Second, method, params, out)
}

func rpcTimeout(ws *websocket.Conn, timeout time.Duration, method string, params, out any) error {
	ws.SetReadDeadline(time.Now().Add(timeout))
	ws.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := ws.WriteJSON(map[string]any{"id": 2, "method": method, "params": params}); err != nil {
		return err
	}
	for {
		var msg struct {
			ID     json.RawMessage
			Method string
			Error  *struct {
				Code    int
				Message string
			}
			Result json.RawMessage
		}
		if err := ws.ReadJSON(&msg); err != nil {
			return err
		}
		if string(msg.ID) != "2" || msg.Method != "" {
			continue
		}
		if msg.Error != nil {
			if method == "thread/read" && msg.Error.Code == -32600 && strings.HasPrefix(msg.Error.Message, "thread not loaded: ") {
				return errNotLoaded
			}
			return &rpcError{method: method, code: msg.Error.Code, message: strings.TrimSpace(msg.Error.Message)}
		}
		if out == nil {
			return nil
		}
		return json.Unmarshal(msg.Result, out)
	}
}

// Only an idle or unloaded thread needs queue --resume. A changed turn
// must be re-evaluated on the next broker lease, never sent down both paths.
func steerMessage(ws *websocket.Conn, m protocol.Message) (bool, error) {
	var out struct {
		Thread struct{ Status struct{ Type string } }
	}
	err := rpc(ws, "thread/read", map[string]any{"threadId": m.To, "includeTurns": false}, &out)
	if errors.Is(err, errNotLoaded) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	switch out.Thread.Status.Type {
	case "idle", "notLoaded":
		return false, nil
	case "active":
	default:
		return false, errors.New("thread unavailable")
	}
	var page struct{ Data []struct{ ID, Status string } }
	params := map[string]any{"threadId": m.To, "limit": 1, "sortDirection": "desc", "itemsView": "notLoaded"}
	if err = rpc(ws, "thread/turns/list", params, &page); err != nil {
		return false, err
	}
	if len(page.Data) != 1 || page.Data[0].ID == "" || page.Data[0].Status != "inProgress" {
		return false, errors.New("active turn changed")
	}
	turn := page.Data[0].ID
	var result struct{ TurnID string }
	input := []map[string]string{{"type": "text", "text": protocol.MessageBody(m.Label, m.Text)}}
	err = rpc(ws, "turn/steer", map[string]any{"threadId": m.To, "expectedTurnId": turn, "input": input}, &result)
	if err != nil {
		return false, err
	}
	if result.TurnID != turn {
		return false, errors.New("unexpected turn ID")
	}
	return true, nil
}

func loadedIDs() ([]string, error) {
	ws, err := connect()
	if err != nil {
		return nil, err
	}
	defer ws.Close()
	var ids []string
	var cursor *string
	for {
		var page struct {
			Data       []string
			NextCursor *string
		}
		if err := rpc(ws, "thread/loaded/list", map[string]any{"cursor": cursor, "limit": 100}, &page); err != nil {
			return nil, err
		}
		ids = append(ids, page.Data...)
		cursor = page.NextCursor
		if cursor == nil {
			return ids, nil
		}
	}
}

func discover() {
	seen := map[string]bool{}
	for {
		ids, err := loadedIDs()
		if err == nil {
			current := map[string]bool{}
			var fresh []string
			for _, id := range ids {
				if !protocol.UUID.MatchString(id) {
					continue
				}
				if seen[id] {
					current[id] = true
				} else {
					fresh = append(fresh, id)
				}
			}
			if len(fresh) > 0 {
				metadata := readTitles(fresh)
				for _, id := range fresh {
					info := metadata[id]
					if info == nil {
						delete(metadata, id)
						continue
					}
					if !info.Subagent {
						if _, err = Call(protocol.Request{Action: "register", Chat: id, Project: "-"}); err != nil {
							continue
						}
					}
					current[id] = true
				}
				if len(metadata) > 0 {
					_, _ = Call(protocol.Request{Action: "titles", Project: "-", Titles: metadata})
				}
			}
			seen = current
		}
		time.Sleep(30 * time.Second)
	}
}
