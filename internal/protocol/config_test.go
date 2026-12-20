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
	if label != "🍊 от Reviewer · Review" || !IncomingMessage(label+"\nOK", false) || IncomingMessage("«"+label+"»", false) {
		t.Fatal("custom signature")
	}
	for _, invalid := range []string{
		cfg + "MANDARIN_CODEX_USER=other\n",
		cfg + "MANDARIN_DEEPSEEK_SESSION_ID=session\n",
		strings.Replace(cfg, "=Reviewer", "=DeepSeek", 1),
		strings.Replace(cfg, "MANDARIN_PROD_ROOT=", "#", 1),
		strings.Replace(cfg, "=/srv/projects\n", "=../work\n", 1),
	} {
		if load(invalid) == nil {
			t.Fatal("invalid configuration accepted")
		}
	}
}
