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
		case opt == "--effort" && q.Effort == "":
			if !inline && len(rest) > 0 {
				value, rest = rest[0], rest[1:]
			}
			if !protocol.EffortLevel.MatchString(value) {
				return nil, errors.New("invalid reasoning effort")
			}
			q.Effort = value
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

func codexEffortSupported(efforts []struct{ ReasoningEffort string }, want string) bool {
	for _, e := range efforts {
		if e.ReasoningEffort == want {
			return true
		}
	}
	return false
}

func codexModelAvailable(ws *websocket.Conn, id, effort string) bool {
	if id != "" && !protocol.ModelID.MatchString(id) {
		return false
	}
	if effort != "" && !protocol.EffortLevel.MatchString(effort) {
		return false
	}
	if id == "" && effort == "" {
		return true
	}
	params := map[string]any{"limit": 100}
	anyEffort := false
	hasDefault := false
	defaultSupportsEffort := false
	for {
		var page struct {
			Data []struct {
				ID                        string
				Model                     string
				IsDefault                 bool
				SupportedReasoningEfforts []struct{ ReasoningEffort string }
			}
			NextCursor string
		}
		if rpc(ws, "model/list", params, &page) != nil {
			return false
		}
		for _, m := range page.Data {
			if id != "" {
				if m.Model == id || m.ID == id {
					return effort == "" || codexEffortSupported(m.SupportedReasoningEfforts, effort)
				}
				continue
			}
			if codexEffortSupported(m.SupportedReasoningEfforts, effort) {
				anyEffort = true
				if m.IsDefault {
					defaultSupportsEffort = true
				}
			}
			if m.IsDefault {
				hasDefault = true
			}
		}
		if page.NextCursor == "" || params["cursor"] == page.NextCursor {
			if id == "" {
				if hasDefault {
					return defaultSupportsEffort
				}
				return anyEffort
			}
			return false
		}
		params["cursor"] = page.NextCursor
	}
}
