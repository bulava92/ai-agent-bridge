package client

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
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

var (
	titleField    = regexp.MustCompile(`(?:^|\s)title:\s*("(?:[^"\\]|\\.)*")`)
	archivedField = regexp.MustCompile(`(?:^|\s)archived:\s*(true|false)\b`)
)

func agyMeta(home, id string) (string, bool) {
	data, _ := os.ReadFile(filepath.Join(home, "annotations", id+".pbtxt"))
	var title string
	if m := titleField.FindSubmatch(data); m != nil {
		title, _ = strconv.Unquote(string(m[1]))
	}
	archived := false
	if m := archivedField.FindSubmatch(data); m != nil {
		archived = string(m[1]) == "true"
	}
	return title, archived
}

func agyTitle(home, id string) string {
	title, _ := agyMeta(home, id)
	return title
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
			title, archived := agyMeta(home, id)
			info := &protocol.ChatInfo{Title: title, Archived: &archived}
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
	for {
		var step struct {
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
		switch {
		case step.Type == "USER_INPUT" && step.Source == "USER_EXPLICIT":
			v.State = "active"
			text, ok := strings.CutPrefix(step.Content, "<USER_REQUEST>")
			body, _, closed := strings.Cut(text, "</USER_REQUEST>")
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
	return visible(q, v, entries)
}

func agySetArchived(id string, archived bool) protocol.View {
	addr, csrf := os.Getenv("ANTIGRAVITY_LS_ADDRESS"), os.Getenv("ANTIGRAVITY_CSRF_TOKEN")
	if addr == "" || csrf == "" {
		return protocol.View{Error: "Antigravity auth unavailable"}
	}
	body := fmt.Sprintf(`{"conversationId":%q,"annotations":{"archived":%t}}`, id, archived)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/product.v1.ConversationService/UpdateConversation", strings.NewReader(body))
	if err != nil {
		return protocol.View{Error: "invalid Antigravity address"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	req.Header.Set("x-antigravity-csrf-token", csrf)
	resp, err := (&http.Client{Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true}}).Do(req)
	if err != nil {
		return protocol.View{Error: "UpdateConversation unreachable"}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return protocol.View{Error: fmt.Sprintf("UpdateConversation failed (%d)", resp.StatusCode)}
	}
	return protocol.View{ID: id}
}

func agyView(q protocol.Request) protocol.View {
	if q.Action == "archive" || q.Action == "restore" {
		return agySetArchived(q.Target, q.Action == "archive")
	}
	if q.Action == "check-model" {
		if !agyModelAvailable(context.Background(), os.Getenv("MANDARIN_AGY_BIN"), q.Model) {
			return protocol.View{Error: "Antigravity model unavailable or catalog inaccessible"}
		}
		return protocol.View{Model: q.Model}
	}
	if q.Action == "create" {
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
