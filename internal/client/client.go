package client

import (
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mandarin/internal/protocol"
)

func Call(q protocol.Request) (protocol.Response, error) {
	var r protocol.Response
	if q.Action == "finish" {
		cursor := execute(protocol.Request{Action: "cursor", Chat: q.Chat, Target: q.Chat})
		if cursor.ID != q.Chat || cursor.Error != "" {
			return r, errors.New("cannot locate the final response in this chat")
		}
		q.Offset = cursor.Next
		q.Fingerprint = cursor.Boundary
	}
	c, err := net.DialTimeout("unix", protocol.SocketPath(), 2*time.Second)
	if err != nil {
		return r, err
	}
	defer c.Close()
	timeout := 45 * time.Second
	if q.Action == "create-task" {
		timeout = 400 * time.Second
	} else if q.Action == "create-review" {
		timeout = 150 * time.Second
	} else if q.Action == "delegate" || q.Action == "create" {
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
			v := execute(protocol.Request{Action: "watch", Chat: r.Watch, Target: r.Watch, Offset: r.Offset, Key: r.WatchGrant, Fingerprint: r.WatchBoundary})
			if state := completionState(r.Watch, v); state != "" {
				done := protocol.Request{Action: "finished", Project: q.Project, Target: r.Watch, Text: state, Key: r.WatchGrant}
				if r.WatchGrant != "" && state == "ready" {
					done.Offset = v.Next - 1
					done.ReportStart = &v.ReportStart
					done.Fingerprint = protocol.Fingerprint(v.Entries[0].Text)
				}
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
	if q.Action == "preflight" || q.Action == "check-scope" {
		if err := checkScope(q); err != nil {
			return protocol.View{Error: err.Error()}
		}
		if q.Action == "check-scope" {
			return protocol.View{ID: q.Chat}
		}
		q.Action = "chat-status"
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

// Check existing components in order, without following a symlink. A task
// may create a file or directory, but cannot enter another checkout.
func checkScope(q protocol.Request) error {
	if q.Rights != protocol.TaskEdit {
		return protocol.CheckPath(q.Scope)
	}
	roots := strings.Split(q.Scope, ",")
	for _, root := range roots {
		if err := protocol.CheckTaskRoot(root); err != nil {
			return err
		}
	}
	for _, file := range q.Paths {
		var root string
		for _, candidate := range roots {
			if strings.HasPrefix(file, candidate+"/") {
				root = candidate
				break
			}
		}
		if root == "" || filepath.Clean(file) != file {
			return errors.New("file outside scope")
		}
		path := root
		for _, part := range strings.Split(strings.TrimPrefix(file, root+"/"), "/") {
			if part == ".git" {
				return errors.New("Git metadata is outside task scope")
			}
			path = filepath.Join(path, part)
			info, err := os.Lstat(path)
			if os.IsNotExist(err) {
				break
			}
			if err != nil || info.Mode()&os.ModeSymlink != 0 {
				return errors.New("invalid task path or symbolic link")
			}
			if path == file && !info.Mode().IsRegular() {
				return errors.New("expected a regular file")
			}
			if info.IsDir() {
				if _, err := os.Lstat(filepath.Join(path, ".git")); !os.IsNotExist(err) {
					return errors.New("nested checkout or inaccessible directory")
				}
			}
		}
	}
	return nil
}
