package client

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"mandarin/internal/protocol"
)

func TestCreateAndRoomFlags(t *testing.T) {
	for _, v := range []string{"", "-flag", "a b", "x/y", "x;id", strings.Repeat("a", 121)} {
		if _, err := CreateArgs([]string{"create", "--model", v, ownerID, "t", "p"}, &protocol.Request{}); err == nil {
			t.Fatal(v)
		}
	}
	for _, flags := range []string{"--model example-v1:2", "--review --model=example-v1:2", "--model example-v1:2 --review"} {
		q := protocol.Request{Action: "create"}
		argv := strings.Fields("create " + flags + " " + ownerID + " title")
		if strings.Contains(flags, "review") {
			argv = append(argv, "/srv/projects/example")
		}
		args, e := CreateArgs(append(argv, "--model"), &q)
		if e != nil || args[1] != ownerID || args[len(args)-1] != "--model" || q.Model != "example-v1:2" || (q.Action == "create-review") != strings.Contains(flags, "review") {
			t.Fatal(q, args, e)
		}
	}
	for _, v := range []string{"send r hi", "send r --to x --to y hi", "send r --to x --all=false hi", "send r --all --all hi", "send r --all --to x hi", "history r --after -1", "create name", "send r --all hi --to x"} {
		if ParseRoom(&protocol.Request{}, strings.Fields(v)) == nil {
			t.Fatal("accepted", v)
		}
	}
	var q protocol.Request
	if ParseRoom(&q, strings.Fields("send r --reply-to p --to u --key k hi")) != nil || q.To != "u" || q.Key != "k" || q.Parent != "p" || q.Text != "hi" {
		t.Fatal(q)
	}
}

func TestAGYModel(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "agy")
	if err := os.WriteFile(bin, []byte(`#!/bin/sh
if [ "$1" = models ]; then printf "Fetching available models...\nID\tName\nexample-model-1\tExample 5.5 (Low)\nother-id  Other\n"; exit; fi
[ "$3" = "--title=test" ] && [ "$4" = "--model=example-model-1" ] || exit 1
echo '{"response":{"newConversation":{"conversationId":"11111111-1111-4111-8111-111111111111"}}}'
`), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MANDARIN_AGY_BIN", bin)
	for _, id := range []string{"example-model", "5.5", "Low", "ID", "Fetching"} {
		if v := agyView(protocol.Request{Action: "check-model", Model: id}); !strings.Contains(v.Error, "unavailable") {
			t.Fatal(id, v)
		}
	}
	for _, id := range []string{"example-model-1", "other-id"} {
		if v := agyView(protocol.Request{Action: "check-model", Model: id}); v.Model != id {
			t.Fatal(id, v)
		}
	}
	for _, action := range []string{"create", "prepare-review"} {
		q := protocol.Request{Action: action, Title: "test", Model: "example-model-1"}
		if v := agyView(q); v.Error != "" || v.ID == "" {
			t.Fatal(v)
		}
	}
}

func TestCodexModel(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "c.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("MANDARIN_CODEX_SOCKET", socket)
	srv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, e := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if e != nil {
			t.Error(e)
			return
		}
		defer ws.Close()
		for {
			var req struct {
				Method string
				ID     int
				Params map[string]any
			}
			if ws.ReadJSON(&req) != nil {
				return
			}
			response := map[string]any{}
			switch req.Method {
			case "initialize":
			case "initialized":
				continue
			case "model/list":
				response["data"] = []map[string]string{{"model": "example-model"}}
			case "thread/start":
				if req.Params["model"] != "example-model" {
					t.Error("wrong model")
				}
				response["thread"] = map[string]string{"id": ownerID}
			default:
				t.Error(req.Method)
				return
			}
			if ws.WriteJSON(map[string]any{"id": req.ID, "result": response}) != nil {
				return
			}
		}
	})}
	go srv.Serve(listener)
	defer srv.Close()
	if v := codexView(protocol.Request{Action: "check-model", Model: "example-model"}); v.Model != "example-model" {
		t.Fatal(v)
	}
	if v := codexView(protocol.Request{Action: "prepare-review", Model: "example-model"}); v.ID != ownerID {
		t.Fatal(v)
	}
	if v := codexView(protocol.Request{Action: "check-model", Model: "unknown"}); !strings.Contains(v.Error, "unavailable") {
		t.Fatal(v)
	}
}

func TestDeepSeekModel(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MANDARIN_WORKSPACE", dir)
	t.Setenv("MANDARIN_DEEPSEEK_HOME", dir)
	bin := filepath.Join(dir, "launcher")
	t.Setenv("MANDARIN_DEEPSEEK_BIN", bin)
	if e := os.WriteFile(bin, []byte("#!/bin/sh\necho \"$@\" >> args\n"), 0700); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(dir, "projects", "test")
	if e := os.MkdirAll(path, 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(path, ownerID+".jsonl"), []byte(fmt.Sprintf(`{"cwd":%q}`, dir)), 0600); e != nil {
		t.Fatal(e)
	}
	for _, title := range []string{"test", ""} {
		if err := startDeepseek(ownerID, title, "prompt", "", "example-model"); err != nil {
			t.Fatal(err)
		}
		for until := time.Now().Add(2 * time.Second); deepseekRuns.isActive(ownerID) && time.Now().Before(until); {
			time.Sleep(time.Millisecond)
		}
	}
	b, e := os.ReadFile(filepath.Join(dir, "args"))
	if e != nil || strings.Count(string(b), "--model example-model") != 2 || !strings.Contains(string(b), "--resume "+ownerID) {
		t.Fatal("model not preserved", e)
	}
}

func TestTaskEditFlags(t *testing.T) {
	rest := []string{ownerID, "UI", "/srv/ui", "edit headings", "API", "/srv/api", "edit routes"}
	for _, prefix := range []string{"create --task-edit --key r1 --parent msg-example --model model-1", "create --model=model-1 --key=r1 --task-edit --parent=msg-example"} {
		q := protocol.Request{Action: "create"}
		_, err := CreateArgs(append(strings.Fields(prefix), rest...), &q)
		if err != nil || q.Action != "create-task" || q.Model != "model-1" || q.Parent != "msg-example" || q.Key != "r1" || q.Target != ownerID || len(q.Parts) != 2 || q.Parts[1].Task != "edit routes" {
			t.Fatal(q, err)
		}
	}
	for _, prefix := range []string{"create --task-edit", "create --task-edit --key r --review", "create --task-edit --task-edit --key r", "create --key r", "create --task-edit --key a --key=b", "create --task-edit --key=", "create --task-edit=x --key a"} {
		if _, err := CreateArgs(append(strings.Fields(prefix), rest...), &protocol.Request{}); err == nil {
			t.Fatal(prefix)
		}
	}
}
