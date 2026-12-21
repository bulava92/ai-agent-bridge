package protocol

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConfig(t *testing.T) {
	b, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "settings.env")
	t.Setenv("MANDARIN_CONFIG", path)
	for _, k := range []string{"MANDARIN_NODE", "MANDARIN_NODE_LABEL", "MANDARIN_REMOTE_NODES"} {
		t.Setenv(k, "")
	}
	for _, line := range strings.Split(string(b), "\n") {
		if key, _, ok := strings.Cut(line, "="); ok && strings.HasPrefix(key, "MANDARIN_") {
			t.Setenv(key, "")
		}
	}
	load := func(s string) error {
		if err := os.WriteFile(path, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
		return LoadConfig()
	}
	cfg := strings.Replace(string(b), "MANDARIN_CODEX_LABEL=Codex", "MANDARIN_CODEX_LABEL=Reviewer", 1)
	if err := load(cfg); err != nil {
		t.Fatal(err)
	}
	label := MessageLabel(Codex, "Review")
	if label != "🍊 от Reviewer · Review" {
		t.Fatal("custom signature")
	}
	multi := cfg + "MANDARIN_NODE=hub\nMANDARIN_NODE_LABEL=Hub\nMANDARIN_REMOTE_NODES=laptop:mandarin-laptop:Laptop,box:mandarin-box\n"
	if err := load(multi); err != nil {
		t.Fatal(err)
	}
	if LocalNode() != "hub" || MessageLabel(Codex, "Review") != "🍊 от Reviewer · Hub · Review" {
		t.Fatal("unexpected hub node label")
	}
	if MessageLabelForNode(Antigravity, "laptop", "Sync") != "🍊 от Antigravity · Laptop · Sync" {
		t.Fatal("unexpected remote node label")
	}
	if MessageLabelForNode(DeepSeek, "box", "") != "🍊 от DeepSeek · box" {
		t.Fatal("unexpected default remote label")
	}
	for _, invalid := range []string{
		cfg + "MANDARIN_CODEX_USER=other\n",
		cfg + "MANDARIN_DEEPSEEK_SESSION_ID=session\n",
		strings.Replace(cfg, "=Reviewer", "=DeepSeek", 1),
		strings.Replace(cfg, "MANDARIN_PROD_ROOT=", "#", 1),
		strings.Replace(cfg, "=/srv/projects\n", "=../work\n", 1),
		multi + "MANDARIN_REMOTE_NODES=dup:other\n",
		cfg + "MANDARIN_NODE=Bad_ID\n",
		cfg + "MANDARIN_NODE=hub\nMANDARIN_REMOTE_NODES=hub:mandarin-hub:Remote\n",
		cfg + "MANDARIN_REMOTE_NODES=laptop:codex:Laptop\n",
		cfg + "MANDARIN_REMOTE_NODES=laptop:mandarin-laptop:\n",
		cfg + "MANDARIN_NODE_LABEL=Hub\nMANDARIN_REMOTE_NODES=laptop:mandarin-laptop:hub\n",
		cfg + "MANDARIN_REMOTE_NODES=a:u1:Same,b:u2:same\n",
	} {
		// Reset optional keys between cases so previous valid values do not leak.
		for _, k := range []string{"MANDARIN_NODE", "MANDARIN_NODE_LABEL", "MANDARIN_REMOTE_NODES"} {
			t.Setenv(k, "")
		}
		if load(invalid) == nil {
			t.Fatalf("invalid configuration accepted: %s", invalid)
		}
	}
}
