package protocol

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

var ModelID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,119}$`)
var EffortLevel = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

func Setting(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func PositiveIntSetting(key string, fallback int) int {
	if v, err := strconv.Atoi(strings.TrimSpace(os.Getenv(key))); err == nil && v >= 1 {
		return v
	}
	return fallback
}

// Use one trusted installation file for background services and interactive
// clients. Never source a shell file or look in the chat's working directory.
func LoadConfig() error {
	f, err := os.Open(Setting("MANDARIN_CONFIG", "/etc/mandarin/mandarin.env"))
	if err != nil {
		return err
	}
	defer f.Close()
	seen := make(map[string]bool)
	scanner := bufio.NewScanner(f)
	for n := 1; scanner.Scan(); n++ {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		switch key {
		case "MANDARIN_AGY_DEFAULT_MODEL", "MANDARIN_GROUP", "MANDARIN_WORKSPACE", "MANDARIN_PROD_ROOT", "MANDARIN_DB", "MANDARIN_SOCKET",
			"MANDARIN_NODE", "MANDARIN_NODE_LABEL", "MANDARIN_REMOTE_NODES",
			"MANDARIN_CODEX_USER", "MANDARIN_ANTIGRAVITY_USER", "MANDARIN_DEEPSEEK_USER",
			"MANDARIN_CODEX_LABEL", "MANDARIN_ANTIGRAVITY_LABEL", "MANDARIN_DEEPSEEK_LABEL",
			"MANDARIN_CODEX_BIN", "MANDARIN_AGY_BIN", "MANDARIN_DEEPSEEK_BIN",
			"MANDARIN_CODEX_SOCKET", "MANDARIN_AGY_HOME", "MANDARIN_DEEPSEEK_HOME",
			"MANDARIN_LIMIT_MINUTE", "MANDARIN_LIMIT_PAIR_10M", "MANDARIN_LIMIT_HOPS",
			"MANDARIN_CREATE_LIMIT_MINUTE", "MANDARIN_CREATE_LIMIT_10M", "MANDARIN_CREATE_LIMIT_GLOBAL_10M":
		default:
			return fmt.Errorf("unknown Mandarin setting at line %d", n)
		}
		if !ok || seen[key] || value == "" {
			return fmt.Errorf("invalid or duplicate Mandarin setting at line %d", n)
		}
		seen[key] = true
		if err := os.Setenv(key, value); err != nil {
			return fmt.Errorf("invalid Mandarin setting at line %d", n)
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	for _, key := range []string{
		"MANDARIN_LIMIT_MINUTE", "MANDARIN_LIMIT_PAIR_10M", "MANDARIN_LIMIT_HOPS",
		"MANDARIN_CREATE_LIMIT_MINUTE", "MANDARIN_CREATE_LIMIT_10M", "MANDARIN_CREATE_LIMIT_GLOBAL_10M",
	} {
		if !seen[key] {
			continue
		}
		if v, err := strconv.Atoi(os.Getenv(key)); err != nil || v < 1 {
			return fmt.Errorf("expected a positive integer for %s", key)
		}
	}
	for _, key := range []string{"MANDARIN_WORKSPACE", "MANDARIN_PROD_ROOT", "MANDARIN_CODEX_BIN", "MANDARIN_AGY_BIN", "MANDARIN_DEEPSEEK_BIN"} {
		path := os.Getenv(key)
		if !seen[key] || !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" || strings.Contains(path, ",") {
			return fmt.Errorf("expected an absolute path for %s", key)
		}
	}
	localUsers := map[string]bool{}
	for _, key := range []string{"MANDARIN_CODEX_USER", "MANDARIN_ANTIGRAVITY_USER", "MANDARIN_DEEPSEEK_USER"} {
		if !seen[key] {
			return fmt.Errorf("missing %s", key)
		}
		user := os.Getenv(key)
		if !validUnixUser(user) || localUsers[user] {
			return fmt.Errorf("invalid or duplicate %s", key)
		}
		localUsers[user] = true
	}
	for _, key := range []string{"MANDARIN_SOCKET", "MANDARIN_DB", "MANDARIN_CODEX_SOCKET", "MANDARIN_AGY_HOME", "MANDARIN_DEEPSEEK_HOME"} {
		if path := os.Getenv(key); path != "" && (!filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/") {
			return fmt.Errorf("invalid path for %s", key)
		}
	}
	if m := os.Getenv("MANDARIN_AGY_DEFAULT_MODEL"); m != "" && !ModelID.MatchString(m) {
		return fmt.Errorf("invalid Antigravity default model")
	}
	localNode := LocalNode()
	if !NodeID.MatchString(localNode) {
		return fmt.Errorf("invalid MANDARIN_NODE")
	}
	localLabel := os.Getenv("MANDARIN_NODE_LABEL")
	if localLabel != "" && !validNodeLabel(localLabel) {
		return fmt.Errorf("invalid MANDARIN_NODE_LABEL")
	}
	remoteNodes, err := ParseRemoteNodes(os.Getenv("MANDARIN_REMOTE_NODES"), localNode, localLabel)
	if err != nil {
		return err
	}
	for _, rn := range remoteNodes {
		if localUsers[rn.User] {
			return fmt.Errorf("remote node user %q duplicates a local user", rn.User)
		}
	}
	labels := map[string]bool{}
	for _, agent := range []string{Codex, Antigravity, DeepSeek} {
		name := signature(agent)
		lower := strings.ToLower(name)
		if name != CleanTitle(name) || strings.Contains(name, " · ") || labels[lower] {
			return fmt.Errorf("invalid or duplicate label for %s", agent)
		}
		labels[lower] = true
	}
	return nil
}
