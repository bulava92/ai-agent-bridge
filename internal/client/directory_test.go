package client

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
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
	if len(titles) != 2 || titles[ownerID] == nil || titles[targetID] != nil {
		t.Fatal("untitled vs missing")
	}
	if err := os.MkdirAll(filepath.Join(home, "brain", targetID), 0700); err != nil {
		t.Fatal(err)
	}
	if _, ok := agyTitles(home, ids)[targetID]; ok {
		t.Fatal("incomplete chat mistaken for deletion")
	}
}
