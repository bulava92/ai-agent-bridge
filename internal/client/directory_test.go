package client

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mandarin/internal/protocol"
)

func TestDirectorySources(t *testing.T) {
	for _, test := range []struct {
		data  string
		child bool
	}{
		{`{"source":"appServer","name":null}`, false},
		{`{"source":{"subAgent":"review"},"name":"Review"}`, true},
		{`{"parentThreadId":"root"}`, true},
	} {
		var thread threadSummary
		if err := json.Unmarshal([]byte(test.data), &thread); err != nil {
			t.Fatal(err)
		}
		if thread.info().Subagent != test.child {
			t.Fatal(test.data)
		}
	}
	home := t.TempDir()
	children := filepath.Join(home, "brain", ownerID, ".system_generated", "subagents")
	for _, dir := range []string{children, filepath.Join(home, "conversations")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{filepath.Join(children, targetID+".json"), filepath.Join(home, "conversations", ownerID+".db")} {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	info := agyTitles(home, []string{ownerID, targetID})
	if info[ownerID] == nil || info[ownerID].Subagent || info[targetID] == nil || !info[targetID].Subagent {
		t.Fatal("wrong AGY subagent detection")
	}
}

func TestAntigravityPresence(t *testing.T) {
	home := t.TempDir()
	ids := []string{ownerID, targetID}
	if len(agyTitles(home, ids)) != 0 {
		t.Fatal("unavailable directory")
	}
	root := filepath.Join(home, "conversations")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ownerID+".db"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	titles := agyTitles(home, ids)
	if len(titles) != 2 || titles[ownerID] == nil || titles[targetID] != nil || titles[ownerID].Archived == nil || *titles[ownerID].Archived {
		t.Fatal("untitled vs missing")
	}
	if err := os.MkdirAll(filepath.Join(home, "annotations"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, "annotations", ownerID+".pbtxt"), []byte("title: \"Test\"\narchived: true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if info := agyTitles(home, []string{ownerID})[ownerID]; info == nil || info.Title != "Test" || info.Archived == nil || !*info.Archived {
		t.Fatalf("expected archived=true from pbtxt, got %+v", info)
	}
	if err := os.MkdirAll(filepath.Join(home, "brain", targetID), 0700); err != nil {
		t.Fatal(err)
	}
	if _, ok := agyTitles(home, ids)[targetID]; ok {
		t.Fatal("incomplete chat mistaken for deletion")
	}
}

func TestAntigravityArchive(t *testing.T) {
	var got string
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			ConversationID string
			Annotations    struct{ Archived bool }
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		got = fmt.Sprintf("%s|%s|%s|%s|%t", r.URL.Path, r.Header.Get("Connect-Protocol-Version"), r.Header.Get("x-antigravity-csrf-token"), body.ConversationID, body.Annotations.Archived)
		w.WriteHeader(status)
	}))
	defer srv.Close()

	t.Setenv("ANTIGRAVITY_LS_ADDRESS", strings.TrimPrefix(srv.URL, "http://"))
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "tok")

	if v := agyView(protocol.Request{Action: "archive", Chat: ownerID, Target: targetID}); v.Error != "" || v.ID != targetID || got != "/product.v1.ConversationService/UpdateConversation|1|tok|"+targetID+"|true" {
		t.Fatalf("archive: %+v got=%q", v, got)
	}
	if v := agyView(protocol.Request{Action: "restore", Chat: ownerID, Target: targetID}); v.Error != "" || !strings.HasSuffix(got, "|false") {
		t.Fatalf("restore: %+v got=%q", v, got)
	}
	status = http.StatusUnauthorized
	if v := agyView(protocol.Request{Action: "archive", Chat: ownerID, Target: targetID}); v.Error == "" || strings.Contains(v.Error, "tok") {
		t.Fatalf("error: %+v", v)
	}
}
