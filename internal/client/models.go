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
	review, batch := false, false
	rest := args[1:]
	for len(rest) > 0 && strings.HasPrefix(rest[0], "-") {
		opt, value, inline := strings.Cut(rest[0], "=")
		rest = rest[1:]
		switch {
		case opt == "--task-edit" && !inline && !review && !batch:
			batch = true
		case opt == "--key" || opt == "--parent":
			if !inline && len(rest) > 0 {
				value, rest = rest[0], rest[1:]
			}
			field := &q.Key
			if opt == "--parent" {
				field = &q.Parent
			}
			if *field != "" || value == "" || strings.HasPrefix(value, "-") {
				return nil, errors.New("invalid or duplicate batch option")
			}
			*field = value
		case opt == "--review" && !inline && !review && !batch:
			review = true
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
	if batch {
		if q.Key == "" || (len(rest) != 7 && len(rest) != 10) || !protocol.UUID.MatchString(rest[0]) {
			return nil, errors.New("usage: mandarin create --task-edit --key KEY [--parent GRANT_ID] [--model MODEL] UUID title scope task title scope task [title scope task] (approval on stdin unless --parent)")
		}
		q.Action, q.Target = "create-task", rest[0]
		for i := 1; i < len(rest); i += 3 {
			q.Parts = append(q.Parts, protocol.TaskPart{Title: rest[i], Scope: rest[i+1], Task: rest[i+2]})
		}
		return []string{q.Action}, nil
	}
	if q.Key != "" || q.Parent != "" {
		return nil, errors.New("--key and --parent require --task-edit")
	}
	if review {
		if len(rest) != 4 {
			return nil, errors.New("usage: mandarin create --review [--model MODEL] reference-UUID title scope task < approval")
		}
		q.Action, q.Title = "create-review", rest[1]
		return []string{q.Action, rest[0], "review", rest[2], rest[3]}, nil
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
