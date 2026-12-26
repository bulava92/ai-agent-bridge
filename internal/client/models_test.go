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
	for _, flags := range []string{"--model example-v1:2", "--model=example-v1:2"} {
		q := protocol.Request{Action: "create"}
		argv := strings.Fields("create " + flags + " " + ownerID + " title")
		args, e := CreateArgs(append(argv, "--model"), &q)
		if e != nil || args[1] != ownerID || args[len(args)-1] != "--model" || q.Model != "example-v1:2" {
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
	q := protocol.Request{Action: "create", Title: "test", Model: "example-model-1"}
	if v := agyView(q); v.Error != "" || v.ID == "" {
		t.Fatal(v)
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
				response["data"] = []map[string]any{{
					"model":     "example-model",
					"isDefault": true,
					"supportedReasoningEfforts": []map[string]string{
						{"reasoningEffort": "medium"},
						{"reasoningEffort": "high"},
					},
				}}
			case "thread/read":
				response["thread"] = map[string]any{"id": req.Params["threadId"], "cwd": "/tmp/ref-project"}
			case "turn/start":
				if want, ok := req.Params["effort"]; ok && want != "high" {
					t.Error("wrong effort", want)
				}
			case "thread/name/set":
			case "thread/start":
				if req.Params["model"] != "example-model" {
					t.Error("wrong model")
				}
				if req.Params["cwd"] != "" && req.Params["cwd"] != "/tmp/ref-project" {
					t.Error("wrong cwd", req.Params["cwd"])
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
	if v := codexView(protocol.Request{Action: "create", Model: "example-model"}); v.ID != ownerID {
		t.Fatal(v)
	}
	if v := codexView(protocol.Request{Action: "check-model", Model: "unknown"}); !strings.Contains(v.Error, "unavailable") {
		t.Fatal(v)
	}
	if v := codexView(protocol.Request{Action: "check-model", Model: "example-model", Effort: "high"}); v.Model != "example-model" || v.Effort != "high" {
		t.Fatal(v)
	}
	if v := codexView(protocol.Request{Action: "check-model", Effort: "medium"}); v.Effort != "medium" {
		t.Fatal(v)
	}
	if v := codexView(protocol.Request{Action: "check-model", Model: "example-model", Effort: "ultra"}); !strings.Contains(v.Error, "unavailable") {
		t.Fatal(v)
	}
	if v := codexView(protocol.Request{Action: "create", Target: "00000000-0000-0000-0000-000000000099", Model: "example-model", Effort: "high"}); v.ID != ownerID {
		t.Fatal(v)
	}
}

func TestCreateEffortFlags(t *testing.T) {
	for _, v := range []string{"", "HIGH", "a b", "x/y", strings.Repeat("a", 33)} {
		if _, err := CreateArgs([]string{"create", "--effort", v, ownerID, "t", "p"}, &protocol.Request{}); err == nil {
			t.Fatal(v)
		}
	}
	for _, flags := range []string{"--model example-v1 --effort high", "--effort=xhigh --model=example-v1"} {
		q := protocol.Request{Action: "create"}
		args, err := CreateArgs(strings.Fields("create "+flags+" "+ownerID+" title prompt"), &q)
		if err != nil || q.Model != "example-v1" || (q.Effort != "high" && q.Effort != "xhigh") || len(args) != 4 {
			t.Fatal(args, q, err)
		}
	}
}

func TestDeepSeekModel(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MANDARIN_WORKSPACE", dir)
	t.Setenv("MANDARIN_PROD_ROOT", filepath.Join(dir, "production"))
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
	if e != nil || strings.Count(string(b), "--model example-model") != 2 || !strings.Contains(string(b), "--resume "+ownerID) || strings.Count(string(b), "--dangerously-skip-permissions") != 2 {
		t.Fatal("model not preserved", e)
	}
}
