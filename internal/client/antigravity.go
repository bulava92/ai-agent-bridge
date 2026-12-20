package client

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"mandarin/internal/protocol"
)

func agyHome() string {
	return protocol.Setting("MANDARIN_AGY_HOME", filepath.Join(os.Getenv("HOME"), ".gemini", "antigravity"))
}

var titleField = regexp.MustCompile(`(?:^|\s)title:\s*("(?:[^"\\]|\\.)*")`)

func agyTitle(home, id string) string {
	data, _ := os.ReadFile(filepath.Join(home, "annotations", id+".pbtxt"))
	if m := titleField.FindSubmatch(data); m != nil {
		title, _ := strconv.Unquote(string(m[1]))
		return title
	}
	return ""
}

func agyTitles(home string, ids []string) map[string]*protocol.ChatInfo {
	titles := make(map[string]*protocol.ChatInfo)
	root := filepath.Join(home, "conversations")
	if info, err := os.Stat(root); err != nil || !info.IsDir() {
		return nil
	}
	// The parent records each child by UUID. Only use the filenames.
	children := map[string]bool{}
	paths, _ := filepath.Glob(filepath.Join(home, "brain", "*", ".system_generated", "subagents", "*.json"))
	for _, path := range paths {
		children[strings.TrimSuffix(filepath.Base(path), ".json")] = true
	}
	for _, id := range ids {
		if children[id] {
			titles[id] = &protocol.ChatInfo{Subagent: true}
			continue
		}
		if !protocol.UUID.MatchString(id) {
			continue
		}
		_, err := os.Stat(filepath.Join(root, id+".db"))
		if err == nil {
			info := &protocol.ChatInfo{Title: agyTitle(home, id)}
			if log, err := os.Stat(filepath.Join(home, "brain", id, ".system_generated", "logs", "transcript_full.jsonl")); err == nil {
				info.UpdatedAt = log.ModTime().Unix()
			}
			titles[id] = info
		} else if os.IsNotExist(err) {
			_, brainErr := os.Stat(filepath.Join(home, "brain", id))
			_, annotationErr := os.Stat(filepath.Join(home, "annotations", id+".pbtxt"))
			if os.IsNotExist(brainErr) && os.IsNotExist(annotationErr) {
				titles[id] = nil
			}
		}
	}
	return titles
}

func agyHistory(r io.Reader, q protocol.Request, v protocol.View) protocol.View {
	dec := json.NewDecoder(bufio.NewReader(r))
	var entries []protocol.Entry
	var question string
	watchGrant := q.Action == "watch" && q.Key != ""
	for {
		var step struct {
			CreatedAt                     string `json:"created_at"`
			Index                         int    `json:"step_index"`
			Type, Source, Content, Status string
			ToolCalls                     []json.RawMessage `json:"tool_calls"`
		}
		err := dec.Decode(&step)
		if err == io.EOF {
			break
		}
		if err != nil {
			return protocol.View{Error: "transcript unavailable"}
		}
		if q.Action == "verify" && step.Type != "USER_INPUT" {
			question = ""
			if step.Type == "SYSTEM_MESSAGE" && protocol.IncomingMessage(step.Content, true) {
				v = protocol.View{Error: protocol.ErrNoApproval.Error()}
			}
			if step.Type == "PLANNER_RESPONSE" && step.Source == "MODEL" && step.Status == "DONE" && len(step.ToolCalls) == 0 {
				question = step.Content
			}
			continue
		}
		if q.Action == "verify" {
			v = protocol.View{Error: protocol.ErrNoApproval.Error()}
			if step.Source != "USER_EXPLICIT" {
				question = ""
				continue
			}
		}
		// Bridge inputs do not advance the visible cursor. Chain their identities
		// so even two identical messages with no answer between them differ.
		if (q.Action == "cursor" || watchGrant) && step.Type == "SYSTEM_MESSAGE" && protocol.IncomingMessage(step.Content, true) {
			v.Boundary = protocol.Fingerprint(fmt.Sprintf("%s/%d/%s/%s", v.Boundary, step.Index, step.CreatedAt, step.Content))
		}
		switch {
		case step.Type == "USER_INPUT" && step.Source == "USER_EXPLICIT":
			v.State = "active"
			text, ok := strings.CutPrefix(step.Content, "<USER_REQUEST>")
			body, _, closed := strings.Cut(text, "</USER_REQUEST>")
			if q.Action == "verify" {
				at, e := time.Parse(time.RFC3339, step.CreatedAt)
				if ok && closed && e == nil {
					v = protocol.VerifyReply(q, body, question, fmt.Sprintf("%d/%s", step.Index, step.CreatedAt), at.Unix())
				}
				question = ""
				continue
			}
			if ok && closed {
				entries = append(entries, protocol.Entry{"user", strings.TrimSpace(body)})
			}
		case step.Type == "PLANNER_RESPONSE" && step.Source == "MODEL":
			v.State = "active"
			if step.Status == "DONE" && step.Content != "" && len(step.ToolCalls) == 0 {
				v.State = "idle"
				entries = append(entries, protocol.Entry{"assistant", step.Content})
			}
		case step.Type == "ERROR_MESSAGE":
			v.State = "failed"
		}
	}
	if q.Action == "verify" {
		return v
	}
	if watchGrant && q.Fingerprint != v.Boundary {
		v.State = "interrupted"
		return v
	}
	return visible(q, v, entries)
}

func agyView(q protocol.Request) protocol.View {
	if q.Action == "check-model" {
		if !agyModelAvailable(context.Background(), os.Getenv("MANDARIN_AGY_BIN"), q.Model) {
			return protocol.View{Error: "Antigravity model unavailable or catalog inaccessible"}
		}
		return protocol.View{Model: q.Model}
	}
	if q.Action == "create" || q.Action == "prepare-review" {
		if q.Action == "prepare-review" {
			// agentapi requires a prompt and returns the UUID only after starting.
			q.Text = "[mandarin] Служебное открытие чата. Задание придёт отдельным сообщением через Mandarin. При уведомлении хука о версии воркера выполни штатный ensure. Не начинай работу без проверки inbox, grant и claim. Не отправляй подтверждение."
		}
		ctx, cancel := context.WithTimeout(context.Background(), 11*time.Second)
		defer cancel()
		bin := os.Getenv("MANDARIN_AGY_BIN")
		args := []string{"agentapi", "new-conversation", "--title=" + q.Title}
		if q.Model != "" {
			args = append(args, "--model="+q.Model)
		}
		data, err := exec.CommandContext(ctx, bin, append(args, q.Text)...).Output()
		var reply struct {
			Response struct {
				NewConversation struct{ ConversationID string }
			}
		}
		if err != nil || json.Unmarshal(data, &reply) != nil || !protocol.UUID.MatchString(reply.Response.NewConversation.ConversationID) {
			return protocol.View{Error: "new-conversation not confirmed, check list before retrying"}
		}
		return protocol.View{ID: reply.Response.NewConversation.ConversationID, Title: q.Title, State: "active"}

	}
	f, err := os.Open(filepath.Join(agyHome(), "brain", q.Target, ".system_generated/logs/transcript_full.jsonl"))
	if err != nil {
		return protocol.View{Error: "no local transcript"}
	}
	defer f.Close()
	return agyHistory(f, q, protocol.View{ID: q.Target, Title: agyTitle(agyHome(), q.Target), State: "unknown"})
}
