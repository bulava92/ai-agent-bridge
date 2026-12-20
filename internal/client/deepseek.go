package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	googleuuid "github.com/google/uuid"

	"mandarin/internal/protocol"
)

func deepseekHome() string {
	return protocol.Setting("MANDARIN_DEEPSEEK_HOME", filepath.Join(os.Getenv("HOME"), ".deepseek-claude"))
}

const (
	deepseekMaxProcs  = 4
	deepseekLeaseWait = 75 * time.Second
	deepseekRunLimit  = 10 * time.Minute
)

type deepseekRunMeta struct {
	title     string
	state     string
	updatedAt int64
}

type deepseekRunner struct {
	mu     sync.Mutex
	active map[string]struct{}
	meta   map[string]deepseekRunMeta
	sem    chan struct{}
}

func newDeepseekRunner(limit int) *deepseekRunner {
	return &deepseekRunner{
		active: make(map[string]struct{}),
		meta:   make(map[string]deepseekRunMeta),
		sem:    make(chan struct{}, limit),
	}
}

func (r *deepseekRunner) tryStart(id, title string) bool {
	select {
	case r.sem <- struct{}{}:
	default:
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, meta := range r.meta {
		if meta.state != "active" && meta.updatedAt < time.Now().Unix()-86400 {
			delete(r.meta, key)
		}
	}
	if _, busy := r.active[id]; busy {
		<-r.sem
		return false
	}
	r.active[id] = struct{}{}
	prev := r.meta[id]
	if title == "" {
		title = prev.title
	}
	r.meta[id] = deepseekRunMeta{title: title, state: "active", updatedAt: time.Now().Unix()}
	return true
}

func (r *deepseekRunner) finish(id, state string) {
	r.mu.Lock()
	delete(r.active, id)
	prev := r.meta[id]
	prev.state = state
	prev.updatedAt = time.Now().Unix()
	r.meta[id] = prev
	r.mu.Unlock()
	<-r.sem
}

func (r *deepseekRunner) isActive(id string) bool {
	r.mu.Lock()
	_, ok := r.active[id]
	r.mu.Unlock()
	return ok
}

func (r *deepseekRunner) lastMeta(id string) (deepseekRunMeta, bool) {
	r.mu.Lock()
	m, ok := r.meta[id]
	r.mu.Unlock()
	return m, ok
}

var deepseekRuns = newDeepseekRunner(deepseekMaxProcs)

func DeepSeekWorker() error {
	for {
		r, err := Call(protocol.Request{Action: "take", Project: "-"})
		switch {
		case err != nil:
			log.Print(err)
			time.Sleep(10 * time.Second)
		case r.Message.ID == "":
			time.Sleep(2 * time.Second)
		default:
			m := r.Message
			if err := startDeepseek(m.To, m.StartTitle, protocol.MessageBody(m.Label, m.Text), m.ID, m.Model); err != nil {
				log.Printf("deepseek %s: %v", m.ID, err)
				deepseekReceipt(m.ID, false)
			}
		}
	}
}

func deepseekReceipt(id string, accepted bool) {
	op := "fail"
	if accepted {
		op = "ack"
	}
	if _, err := Call(protocol.Request{Action: op, Target: id}); err != nil {
		log.Print(err)
	} else {
		log.Print(op, " ", id)
	}
}

// A long turn can outlive the broker lease. Confirm that this exact input
// reached the session before acknowledging a running or failed process.
func deepseekReceived(path string, offset int64, text string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	if _, err = f.Seek(offset, io.SeekStart); err != nil {
		return false
	}
	dec := json.NewDecoder(f)
	for {
		var rec deepseekRecord
		if dec.Decode(&rec) != nil {
			return false
		}
		if rec.Type == "user" && !rec.IsSidechain && !rec.IsMeta {
			if body, _ := extractDeepseekText(rec.Message.Content); body == strings.TrimSpace(text) {
				return true
			}
		}
	}
}

func startDeepseek(id, title, text, delivery, model string) error {
	var path string
	var offset int64
	cwd := os.Getenv("MANDARIN_WORKSPACE")
	args := []string{"-p", "--output-format", "json"}
	if model != "" {
		if !protocol.ModelID.MatchString(model) {
			return errors.New("invalid DeepSeek model")
		}
		args = append(args, "--model", model)
	}
	if title != "" {
		args = append(args, "--session-id", id, "--name", title)
	} else {
		path = findDeepseekTranscript(deepseekHome(), id)
		info, err := os.Stat(path)
		if err != nil {
			return errors.New("no local transcript")
		}
		offset = info.Size()
		cwd = deepseekSessionCWD(path)
		if cwd == "" {
			return errors.New("session directory unavailable")
		}
		args = append(args, "--resume", id)
	}
	if !deepseekRuns.tryStart(id, title) {
		return errors.New("deepseek session or worker busy")
	}

	// Only the public Mandarin commands used by the chat may run unattended.
	args = append(args, "--allowedTools")
	for _, op := range strings.Fields("inbox list health origin register send reply status read search result chat-status create batch preflight grants grant claim check finish archive restore share revoke cancel") {
		args = append(args, "Bash(/usr/local/bin/mandarin "+op+":*)")
	}
	args = append(args, "Bash(/usr/local/bin/mandarin room list)", "Bash(/usr/local/bin/mandarin room history:*)", "Bash(/usr/local/bin/mandarin room send:*)")
	ctx, cancel := context.WithTimeout(context.Background(), deepseekRunLimit)
	cmd := exec.CommandContext(ctx, os.Getenv("MANDARIN_DEEPSEEK_BIN"), args...)
	cmd.Dir = cwd
	cmd.Stdin = strings.NewReader(text)
	cmd.Env = append(os.Environ(), "CLAUDE_CONFIG_DIR="+deepseekHome(), "MANDARIN_DEEPSEEK_SESSION_ID="+id)
	if err := cmd.Start(); err != nil {
		cancel()
		deepseekRuns.finish(id, "failed")
		return errors.New("deepseek process start failed")
	}
	go func() {
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		var err error
		if delivery == "" {
			err = <-done
		} else {
			hasReceipt := func() bool {
				if path == "" {
					path = findDeepseekTranscript(deepseekHome(), id)
				}
				return deepseekReceived(path, offset, text)
			}
			select {
			case err = <-done:
				deepseekReceipt(delivery, err == nil || hasReceipt())
			case <-time.After(deepseekLeaseWait):
				received := hasReceipt()
				if !received {
					cancel()
				}
				deepseekReceipt(delivery, received)
				err = <-done
			}
		}
		state := "idle"
		if ctx.Err() != nil {
			state = "interrupted"
		} else if err != nil {
			state = "failed"
		}
		deepseekRuns.finish(id, state)
	}()
	return nil
}

func deepseekView(q protocol.Request) protocol.View {
	if q.Action == "create" || q.Action == "prepare-review" {
		id := googleuuid.NewString()
		if q.Action == "prepare-review" {
			return protocol.View{ID: id}
		}
		if err := startDeepseek(id, q.Title, q.Text, "", q.Model); err != nil {
			return protocol.View{Error: err.Error()}
		}
		return protocol.View{ID: id, Title: q.Title, State: "active"}
	}
	if q.Action == "watch" && deepseekRuns.isActive(q.Target) {
		return protocol.View{}
	}
	if q.Action == "verify" && deepseekRuns.isActive(q.Target) {
		return protocol.View{Error: protocol.ErrNoApproval.Error()}
	}

	meta, hasMeta := deepseekRuns.lastMeta(q.Target)
	path := findDeepseekTranscript(deepseekHome(), q.Target)
	if path == "" {
		if q.Action == "verify" {
			return protocol.View{Error: protocol.ErrNoApproval.Error()}
		}
		if hasMeta {
			return protocol.View{ID: q.Target, Title: meta.title, State: meta.state}
		}
		return protocol.View{Error: "no local transcript"}
	}

	f, err := os.Open(path)
	if err != nil {
		if q.Action == "verify" {
			return protocol.View{Error: protocol.ErrNoApproval.Error()}
		}
		return protocol.View{Error: "no local transcript"}
	}
	defer f.Close()

	base := protocol.View{ID: q.Target, State: "unknown"}
	if q.Action == "watch" && q.Key != "" && hasMeta {
		base.State = meta.state
	}
	if hasMeta && meta.title != "" {
		base.Title = meta.title
	}
	v := deepseekHistory(f, q, base)
	if q.Action == "verify" {
		return v
	}
	if deepseekRuns.isActive(q.Target) {
		v.State = "active"
		if q.Action == "result" || q.Action == "watch" {
			v.Entries = nil
		}
	} else if hasMeta && (meta.state == "failed" || meta.state == "interrupted") && v.State != "idle" {
		v.State = meta.state
	}
	return v
}

type deepseekRecord struct {
	Type         string `json:"type"`
	UUID         string `json:"uuid"`
	Timestamp    string `json:"timestamp"`
	IsSidechain  bool   `json:"isSidechain"`
	IsMeta       bool   `json:"isMeta"`
	Entrypoint   string `json:"entrypoint"`
	PromptSource string `json:"promptSource"`
	TurnOrigin   string `json:"turnOrigin"`
	CustomTitle  string `json:"customTitle"`
	Summary      string `json:"summary"`
	Message      struct {
		Role       string          `json:"role"`
		Content    json.RawMessage `json:"content"`
		StopReason string          `json:"stop_reason"`
	} `json:"message"`
}

func extractDeepseekText(raw json.RawMessage) (string, bool) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return "", false
	}
	if trimmed[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return strings.TrimSpace(s), false
		}
		return "", false
	}
	if trimmed[0] == '[' {
		var blocks []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(raw, &blocks) != nil {
			return "", false
		}
		var parts []string
		hasToolUse := false
		for _, b := range blocks {
			switch b.Type {
			case "text":
				if t := strings.TrimSpace(b.Text); t != "" {
					parts = append(parts, t)
				}
			case "tool_use":
				hasToolUse = true
			}
		}
		return strings.Join(parts, "\n"), hasToolUse
	}
	return "", false
}

func isAutomatedDeepseekUser(rec deepseekRecord) bool {
	ep := strings.ToLower(strings.TrimSpace(rec.Entrypoint))
	ps := strings.ToLower(strings.TrimSpace(rec.PromptSource))
	to := strings.ToLower(strings.TrimSpace(rec.TurnOrigin))
	if ep != "cli" || rec.UUID == "" || rec.Message.Role != "user" {
		return true
	}
	if strings.HasPrefix(ps, "sdk") || ps == "hook" || ps == "system" {
		return true
	}
	if strings.HasPrefix(to, "sdk") || to == "hook" || to == "system" {
		return true
	}
	return false
}

func deepseekHistory(r io.Reader, q protocol.Request, v protocol.View) protocol.View {
	dec := json.NewDecoder(bufio.NewReader(r))
	var entries []protocol.Entry
	var summaryTitle, question string
	grantWatch := q.Action == "watch" && q.Key != ""
	// A partial text block without a stop reason is conclusive only when
	// our worker has already observed the process exit successfully.
	allowMissingStop := !grantWatch || v.State == "idle"

	if q.Action == "verify" {
		v = protocol.View{Error: protocol.ErrNoApproval.Error()}
	}

	for {
		var rec deepseekRecord
		err := dec.Decode(&rec)
		if err == io.EOF {
			break
		}
		if err != nil {
			return protocol.View{Error: "transcript unavailable"}
		}
		if rec.IsSidechain {
			continue
		}

		previous := question
		question = ""
		switch rec.Type {
		case "custom-title":
			if t := strings.TrimSpace(rec.CustomTitle); t != "" {
				v.Title = t
			}
		case "summary":
			if t := strings.TrimSpace(rec.Summary); t != "" {
				summaryTitle = t
			}
		case "user":
			if rec.IsMeta {
				continue
			}
			text, _ := extractDeepseekText(rec.Message.Content)
			if text == "" {
				// Tool result or non-text user payload inside an active turn.
				if q.Action != "verify" {
					v.State = "active"
				}
				continue
			}
			if q.Action == "verify" {
				// Any newer text input invalidates previous approvals.
				v = protocol.View{Error: protocol.ErrNoApproval.Error()}
				if isAutomatedDeepseekUser(rec) {
					continue
				}
				at, e := time.Parse(time.RFC3339, rec.Timestamp)
				if e != nil {
					continue
				}
				v = protocol.VerifyReply(q, text, previous, rec.UUID, at.Unix())
				continue
			}
			v.State = "active"
			entries = append(entries, protocol.Entry{Role: "user", Text: text})
		case "assistant":
			text, hasToolUse := extractDeepseekText(rec.Message.Content)
			if q.Action == "verify" {
				if !hasToolUse && rec.Message.StopReason == "end_turn" {
					question = text
				}
				continue
			}
			if hasToolUse || rec.Message.StopReason == "tool_use" {
				v.State = "active"
				continue
			}
			if text != "" {
				entries = append(entries, protocol.Entry{Role: "assistant", Text: text})
				if rec.Message.StopReason == "end_turn" || rec.Message.StopReason == "" && allowMissingStop {
					v.State = "idle"
				} else if grantWatch {
					v.State = "active"
				}
			}
		}
	}

	if q.Action == "verify" {
		return v
	}
	if v.Title == "" && summaryTitle != "" {
		v.Title = summaryTitle
	}
	return visible(q, v, entries)
}

func findDeepseekTranscript(home, id string) string {
	if !protocol.UUID.MatchString(id) {
		return ""
	}
	matches, _ := filepath.Glob(filepath.Join(home, "projects", "*", id+".jsonl"))
	if len(matches) == 0 {
		return ""
	}
	best := matches[0]
	var bestMod int64
	for _, p := range matches {
		if info, err := os.Stat(p); err == nil && info.ModTime().Unix() >= bestMod {
			best = p
			bestMod = info.ModTime().Unix()
		}
	}
	return best
}

func deepseekSessionCWD(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	dec := json.NewDecoder(bufio.NewReader(f))
	for i := 0; i < 64; i++ {
		var rec struct {
			CWD string `json:"cwd"`
		}
		if err := dec.Decode(&rec); err != nil {
			break
		}
		if rec.CWD != "" && filepath.IsAbs(rec.CWD) {
			if info, err := os.Stat(rec.CWD); err == nil && info.IsDir() {
				return rec.CWD
			}
		}
	}
	return ""
}

func deepseekTitles(ids []string) map[string]*protocol.ChatInfo {
	return deepseekTitlesAt(deepseekHome(), ids)
}

func deepseekTitlesAt(home string, ids []string) map[string]*protocol.ChatInfo {
	projectsDir := filepath.Join(home, "projects")
	if info, err := os.Stat(projectsDir); err != nil || !info.IsDir() {
		return nil
	}

	children := map[string]bool{}
	subPaths, _ := filepath.Glob(filepath.Join(projectsDir, "*", "*", "subagents", "*.jsonl"))
	for _, p := range subPaths {
		name := strings.TrimSuffix(filepath.Base(p), ".jsonl")
		name = strings.TrimPrefix(name, "agent-")
		if protocol.UUID.MatchString(name) {
			children[name] = true
		}
	}

	titles := make(map[string]*protocol.ChatInfo)
	for _, id := range ids {
		if !protocol.UUID.MatchString(id) {
			continue
		}
		if children[id] {
			titles[id] = &protocol.ChatInfo{Subagent: true}
			continue
		}
		path := findDeepseekTranscript(home, id)
		if path == "" {
			if !deepseekRuns.isActive(id) {
				titles[id] = nil
			}
			continue
		}
		info, err := os.Stat(path)
		if err != nil {
			continue
		}
		title, isSub := deepseekFileMeta(path)
		if isSub {
			titles[id] = &protocol.ChatInfo{Subagent: true}
			continue
		}
		titles[id] = &protocol.ChatInfo{Title: title, UpdatedAt: info.ModTime().Unix()}
	}
	return titles
}

func deepseekFileMeta(path string) (string, bool) {
	f, err := os.Open(path)
	if err != nil {
		return "", false
	}
	defer f.Close()
	dec := json.NewDecoder(bufio.NewReader(f))
	var custom, summary string
	hasRecords := false
	hasMain := false
	for {
		var rec struct {
			Type        string `json:"type"`
			IsSidechain bool   `json:"isSidechain"`
			CustomTitle string `json:"customTitle"`
			Summary     string `json:"summary"`
		}
		err := dec.Decode(&rec)
		if err == io.EOF {
			break
		}
		if err != nil {
			break
		}
		if rec.Type == "user" || rec.Type == "assistant" {
			hasRecords = true
			if !rec.IsSidechain {
				hasMain = true
			}
		}
		switch rec.Type {
		case "custom-title":
			if t := strings.TrimSpace(rec.CustomTitle); t != "" {
				custom = t
			}
		case "summary":
			if t := strings.TrimSpace(rec.Summary); t != "" {
				summary = t
			}
		}
	}
	if hasRecords && !hasMain {
		return "", true
	}
	if custom != "" {
		return custom, false
	}
	return summary, false
}
