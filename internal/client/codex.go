package client

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/sys/unix"

	"mandarin/internal/protocol"
)

// A failed title refresh must not cause a second turn.
func startCodexTurn(ws *websocket.Conn, id, title, text string) (string, error) {
	input := []map[string]string{{"type": "text", "text": text}}
	if err := rpc(ws, "turn/start", map[string]any{"threadId": id, "input": input}, nil); err != nil {
		return "", err
	}
	if rpc(ws, "thread/name/set", map[string]string{"threadId": id, "name": title}, nil) != nil {
		return "", nil
	}
	return title, nil
}

func deliver(m protocol.Message) error {
	ws, err := connect()
	if err != nil {
		if m.StartTitle == "" && (errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ECONNREFUSED)) {
			return queueMessage(m)
		}
		return err
	}
	defer ws.Close()
	if m.StartTitle != "" {
		_, err := startCodexTurn(ws, m.To, m.StartTitle, protocol.MessageBody(m.Label, m.Text))
		return err
	}
	steered, err := steerMessage(ws, m)
	if err != nil {
		return err
	}
	if steered {
		log.Printf("%s: turn/steer accepted", m.ID)
		return nil
	}
	return queueMessage(m)
}

func queueMessage(m protocol.Message) error {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	text := protocol.MessageBody(m.Label, m.Text)
	cmd := exec.CommandContext(ctx, os.Getenv("MANDARIN_CODEX_BIN"), "queue", "--thread", m.To, "--resume", "--message", text)
	// Successful queueing and waking a session are separate outcomes.
	var warnings strings.Builder
	cmd.Stderr = &warnings
	if err := cmd.Run(); err != nil {
		return err
	}
	if warnings.Len() > 0 {
		log.Printf("%s: queue accepted with a warning, wake not confirmed", m.ID)
	}
	return nil
}

func CodexWorker() {
	go discover()
	for {
		r, err := Call(protocol.Request{Action: "take", Project: "-"})
		switch {
		case err != nil:
			log.Print(err)
			time.Sleep(10 * time.Second)
		case r.Message.ID == "":
			time.Sleep(2 * time.Second)
		default:
			op := "ack"
			if e := deliver(r.Message); e != nil {
				log.Printf("codex delivery %s: %v", r.Message.ID, e)
				op = "fail"
			}
			if _, e := Call(protocol.Request{Action: op, Target: r.Message.ID}); e != nil {
				log.Print(e)
			} else {
				log.Print(op, " ", r.Message.ID)
			}
		}
	}
}

type thread struct {
	ID, Name string
	Status   struct{ Type string }
	Turns    []struct {
		ID        string
		StartedAt int64
		Status    string
		Items     []struct {
			Type, Phase, Text string
			StartedAtMs       int64
			Content           json.RawMessage
		}
	}
}

func (t thread) view(q protocol.Request) protocol.View {
	v := protocol.View{ID: t.ID, Title: t.Name, State: t.Status.Type}
	var entries []protocol.Entry
	for _, turn := range t.Turns {
		for _, item := range turn.Items {
			switch item.Type {
			case "userMessage":
				var parts []struct{ Type, Text string }
				if json.Unmarshal(item.Content, &parts) != nil {
					continue
				}
				for _, part := range parts {
					if part.Type == "text" {
						entries = append(entries, protocol.Entry{"user", part.Text})
					}
				}
			case "agentMessage":
				if item.Text != "" && (item.Phase == "" || item.Phase == "final_answer") {
					entries = append(entries, protocol.Entry{"assistant", item.Text})
				}
			}
		}
	}
	if n := len(t.Turns); n > 0 {
		switch last := t.Turns[n-1].Status; last {
		case "failed", "interrupted":
			v.State = last
		case "inProgress":
			v.State = "active"
		case "completed":
			if v.State == "notLoaded" {
				v.State = "idle"
			}
		}
	}
	if q.Action == "watch" && v.State == "idle" && (len(t.Turns) == 0 || t.Turns[len(t.Turns)-1].Status != "completed") {
		return protocol.View{}
	}
	return visible(q, v, entries)
}

func codexView(q protocol.Request) protocol.View {
	ws, err := connect()
	if err != nil {
		return protocol.View{Error: "Codex unavailable"}
	}
	defer ws.Close()
	var out struct{ Thread thread }
	if q.Action == "check-model" {
		if !codexModelAvailable(ws, q.Model) {
			return protocol.View{Error: "Codex model unavailable"}
		}
		return protocol.View{Model: q.Model}
	}
	if q.Action == "create" || q.Action == "prepare-review" {
		params := map[string]any{"cwd": os.Getenv("MANDARIN_WORKSPACE"), "ephemeral": false}
		if q.Model != "" {
			params["model"] = q.Model
		}
		if rpc(ws, "thread/start", params, &out) != nil || !protocol.UUID.MatchString(out.Thread.ID) {
			return protocol.View{Error: "thread/start failed"}
		}
		id := out.Thread.ID
		if q.Action == "prepare-review" {
			return protocol.View{ID: id}
		}
		v := protocol.View{ID: id, State: "active"}
		if v.Title, err = startCodexTurn(ws, id, q.Title, q.Text); err != nil {
			v.State = "turn_failed"
		}
		return v
	}
	// Avoid fetching a busy thread's entire history on each completion check.
	if q.Action == "watch" {
		var meta struct{ Thread thread }
		if rpc(ws, "thread/read", map[string]any{"threadId": q.Target, "includeTurns": false}, &meta) != nil || meta.Thread.Status.Type == "active" {
			return protocol.View{}
		}
	}
	if rpc(ws, "thread/read", map[string]any{"threadId": q.Target, "includeTurns": q.Action != "chat-status"}, &out) != nil {
		return protocol.View{Error: "thread/read failed"}
	}
	if q.Action == "verify" {
		return out.Thread.verify(q)
	}
	return out.Thread.view(q)
}

type threadSummary struct {
	ID, Name, ParentThreadID string
	UpdatedAt                int64
	Source                   json.RawMessage
}

func (t threadSummary) info() *protocol.ChatInfo {
	var src struct{ SubAgent json.RawMessage }
	if len(t.Source) > 0 && t.Source[0] == '{' {
		json.Unmarshal(t.Source, &src)
	}
	return &protocol.ChatInfo{Title: t.Name, UpdatedAt: t.UpdatedAt, Subagent: t.ParentThreadID != "" || src.SubAgent != nil}
}

func codexTitles(ids []string) map[string]*protocol.ChatInfo {
	ws, err := connect()
	if err != nil {
		return nil
	}
	defer ws.Close()
	titles := make(map[string]*protocol.ChatInfo)
	for len(ids) > 0 {
		n := min(len(ids), 100)
		for _, archived := range []bool{false, true} {
			var out struct {
				Data       []threadSummary
				NextCursor *string
			}
			params := map[string]any{"includedThreadIds": ids[:n], "archived": archived, "modelProviders": []string{}, "limit": 100,
				"sourceKinds": []string{"cli", "vscode", "exec", "appServer", "subAgent", "subAgentReview", "subAgentCompact", "subAgentThreadSpawn", "subAgentOther", "unknown"}}
			if rpc(ws, "thread/list", params, &out) != nil || out.NextCursor != nil || out.Data == nil {
				return titles
			}
			for _, t := range out.Data {
				titles[t.ID] = t.info()
			}
		}
		// Unindexed sessions can still be open. Only count an explicit negative
		// response after checking both the live and native archive indexes.
		for _, id := range ids[:n] {
			if _, ok := titles[id]; ok {
				continue
			}
			var out struct{ Thread threadSummary }
			err := rpc(ws, "thread/read", map[string]any{"threadId": id, "includeTurns": false}, &out)
			if err == errNotLoaded {
				titles[id] = nil
			} else if err == nil && out.Thread.ID == id {
				titles[id] = out.Thread.info()
			}
		}
		ids = ids[n:]
	}
	return titles
}

func (t thread) verify(q protocol.Request) protocol.View {
	if t.ID != q.Chat || len(t.Turns) == 0 {
		return protocol.View{Error: protocol.ErrNoApproval.Error()}
	}
	turn := t.Turns[len(t.Turns)-1]
	if turn.ID == "" {
		return protocol.View{Error: protocol.ErrNoApproval.Error()}
	}
	for i := len(turn.Items) - 1; i >= 0; i-- {
		item := turn.Items[i]
		if item.Type != "userMessage" {
			continue
		}
		var parts []struct{ Type, Text string }
		if json.Unmarshal(item.Content, &parts) != nil {
			break
		}
		for _, part := range parts {
			if part.Type == "text" && protocol.IncomingMessage(part.Text, false) {
				return protocol.View{Error: protocol.ErrNoApproval.Error()}
			}
		}
		if len(parts) != 1 || parts[0].Type != "text" {
			break
		}
		// A reply may steer a turn that started hours earlier. Use the
		// app-server timestamp of the exact user item we verify. Older
		// records with no item time keep their conservative turn bound.
		at := turn.StartedAt
		if item.StartedAtMs > 0 {
			at = item.StartedAtMs / 1000
		}
		body := strings.TrimSpace(parts[0].Text)
		if strings.HasPrefix(body, "<send_user_message_question_reply>") && strings.HasSuffix(body, "</send_user_message_question_reply>") {
			var replies []struct{ Question, Answer, QuestionItemID string }
			raw := strings.TrimSuffix(strings.TrimPrefix(body, "<send_user_message_question_reply>"), "</send_user_message_question_reply>")
			if json.Unmarshal([]byte(raw), &replies) != nil {
				break
			}
			allYes := len(replies) > 0
			for _, reply := range replies {
				answer := strings.ToLower(strings.TrimSpace(reply.Answer))
				yes := answer == "да" || strings.HasPrefix(answer, "да,") || strings.HasPrefix(answer, "да ") || strings.HasPrefix(answer, "разрешаю") || answer == "yes"
				split := q.Rights == protocol.TaskEdit && protocol.ConfirmsSplit(reply.Question, q.Split)
				if (q.Rights == "review" || split) && (answer == "выдай" || answer == "давай" || answer == "подтверждаю") {
					yes = true
				}
				if !yes {
					allYes = false
				}
				if reply.QuestionItemID != "" && yes && q.Approval == reply.Question+"\n"+reply.Answer {
					return protocol.VerifyText(q, q.Approval, turn.ID+"/question/"+reply.QuestionItemID, at)
				}
			}
			if allYes && q.DevRights() {
				continue
			}
			break
		}
		var question string
		if i == 0 && len(t.Turns) > 1 {
			prev := t.Turns[len(t.Turns)-2]
			if prev.Status == "completed" && len(prev.Items) > 0 {
				last := prev.Items[len(prev.Items)-1]
				if last.Type == "agentMessage" && (last.Phase == "final_answer" || last.Phase == "") {
					question = last.Text
				}
			}
		}
		return protocol.VerifyReply(q, body, question, turn.ID, at)
	}
	return protocol.View{Error: protocol.ErrNoApproval.Error()}
}
