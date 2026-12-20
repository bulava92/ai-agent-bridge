package client

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"mandarin/internal/protocol"
)

// Parse flags only before the reference UUID. The prompt is always literal.
func CreateArgs(args []string, q *protocol.Request) ([]string, error) {
	rest := args[1:]
	for len(rest) > 0 && strings.HasPrefix(rest[0], "-") {
		opt, value, inline := strings.Cut(rest[0], "=")
		rest = rest[1:]
		switch {
		case opt == "--model" && q.Model == "":
			if !inline && len(rest) > 0 {
				value, rest = rest[0], rest[1:]
			}
			if !protocol.ModelID.MatchString(value) {
				return nil, errors.New("invalid model ID")
			}
			q.Model = value
		default:
			return nil, errors.New("unknown or duplicate create option")
		}
	}
	return append([]string{"create"}, rest...), nil
}

func agyModelAvailable(ctx context.Context, bin, id string) bool {
	if !protocol.ModelID.MatchString(id) {
		return false
	}
	switch id {
	case "flash", "flash_lite", "pro":
		return true
	}
	// agentapi silently substitutes flash on an unknown ID.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	data, err := exec.CommandContext(ctx, bin, "models").Output()
	if err != nil {
		return false
	}
	// The remaining columns contain display names and version numbers.
	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		key, _, row := strings.Cut(line, "\t")
		if !row {
			key, _, row = strings.Cut(line, "  ")
		}
		if row && strings.TrimSpace(key) == id && !strings.EqualFold(id, "ID") {
			return true
		}
	}
	return false
}

func codexModelAvailable(ws *websocket.Conn, id string) bool {
	if !protocol.ModelID.MatchString(id) {
		return false
	}
	params := map[string]any{"limit": 100}
	for {
		var page struct {
			Data       []struct{ ID, Model string }
			NextCursor string
		}
		if rpc(ws, "model/list", params, &page) != nil {
			return false
		}
		for _, m := range page.Data {
			if m.Model == id || m.ID == id {
				return true
			}
		}
		if page.NextCursor == "" || params["cursor"] == page.NextCursor {
			return false
		}
		params["cursor"] = page.NextCursor
	}
}
