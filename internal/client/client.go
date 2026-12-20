package client

import (
	"encoding/json"
	"errors"
	"net"
	"time"

	"mandarin/internal/protocol"
)

func Call(q protocol.Request) (protocol.Response, error) {
	var r protocol.Response
	c, err := net.DialTimeout("unix", protocol.SocketPath(), 2*time.Second)
	if err != nil {
		return r, err
	}
	defer c.Close()
	timeout := 45 * time.Second
	if q.Action == "create" {
		timeout = 80 * time.Second
	}
	c.SetDeadline(time.Now().Add(timeout))
	if err = json.NewEncoder(c).Encode(q); err != nil {
		return r, err
	}
	if err = json.NewDecoder(c).Decode(&r); err != nil {
		return r, err
	}
	if r.Error != "" {
		return r, errors.New(r.Error)
	}
	if q.Action == "take" {
		if r.Task != nil {
			v := execute(*r.Task)
			return Call(protocol.Request{Action: "complete", Key: r.Task.Key, Project: q.Project, View: &v})
		}
		if r.Watch != "" {
			v := execute(protocol.Request{Action: "watch", Chat: r.Watch, Target: r.Watch})
			if state := completionState(r.Watch, v); state != "" {
				done := protocol.Request{Action: "finished", Project: q.Project, Target: r.Watch, Text: state}
				if _, err := Call(done); err != nil {
					return r, err
				}
			}
		}
		if len(r.Refresh) > 0 {
			titles := readTitles(r.Refresh)
			if len(titles) > 0 {
				return Call(protocol.Request{Action: "titles", Project: q.Project, Titles: titles})
			}
		}
	}
	return r, nil
}

func execute(q protocol.Request) protocol.View {
	if !protocol.UUID.MatchString(q.Target) || !protocol.UUID.MatchString(q.Chat) {
		return protocol.View{Error: "invalid chat"}
	}
	switch protocol.LocalAgent() {
	case protocol.Codex:
		return codexView(q)
	case protocol.Antigravity:
		return agyView(q)
	case protocol.DeepSeek:
		return deepseekView(q)
	default:
		return protocol.View{Error: "unknown adapter"}
	}
}

func readTitles(ids []string) map[string]*protocol.ChatInfo {
	switch protocol.LocalAgent() {
	case protocol.Antigravity:
		return agyTitles(agyHome(), ids)
	case protocol.DeepSeek:
		return deepseekTitles(ids)
	case protocol.Codex:
		return codexTitles(ids)
	default:
		return nil
	}
}
