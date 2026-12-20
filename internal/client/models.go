package client

import (
	"context"
	"errors"
	"os/exec"
	"regexp"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"mandarin/internal/protocol"
)

// Parse flags only before the reference UUID. The prompt is always literal.
func CreateArgs(args []string, q *protocol.Request) ([]string, error) {
	review := false
	rest := args[1:]
	for len(rest) > 0 && strings.HasPrefix(rest[0], "-") {
		opt := rest[0]
		rest = rest[1:]
		switch {
		case opt == "--review" && !review:
			review = true
		case (opt == "--model" || strings.HasPrefix(opt, "--model=")) && q.Model == "":
			value, inline := strings.CutPrefix(opt, "--model=")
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
	if review {
		if len(rest) != 4 {
			return nil, errors.New("usage: mandarin create --review [--model MODEL] reference-UUID title scope task < approval")
		}
		q.Action, q.Title = "create-review", rest[1]
		return []string{q.Action, rest[0], "review", rest[2], rest[3]}, nil
	}
	return append([]string{"create"}, rest...), nil
}

var modelToken = regexp.MustCompile(`[A-Za-z0-9._:-]+`)

func agyModelAvailable(ctx context.Context, bin, id string) bool {
	if !protocol.ModelID.MatchString(id) {
		return false
	}
	switch id {
	case "flash", "flash_lite", "pro":
		return true
	}
	// agentapi silently substitutes flash on an unknown ID.
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	data, err := exec.CommandContext(ctx, bin, "models").Output()
	if err != nil {
		return false
	}
	for _, token := range modelToken.FindAllString(string(data), -1) {
		if token == id && strings.ContainsAny(id, "-._:") {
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
