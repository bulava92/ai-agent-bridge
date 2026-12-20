package protocol

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
)

func Workspace() string { return Setting("MANDARIN_WORKSPACE", "/srv/projects") }

// DevRights reports whether every right is a routine DEV operation that does
// not require verbatim shell quoting or single-issue lockouts inside Workspace.
func (q Request) DevRights() bool {
	if q.Rights == "" {
		return false
	}
	for _, right := range strings.Split(q.Rights, ",") {
		switch right {
		case TaskEdit, "review", "edit", "test", "build", "commit", "push", "gitea":
		default:
			return false
		}
	}
	return true
}

// RepositoryGrant requires exact DEV checkouts for every root in scope.
// General network access is separate from Gitea issue operations.
func (q Request) RepositoryGrant() bool {
	if q.Rights == TaskEdit {
		return true
	}
	hasRepoRight := false
	for _, right := range strings.Split(q.Rights, ",") {
		switch right {
		case "commit", "push", "gitea":
			hasRepoRight = true
		case "test", "build":
		default:
			return false
		}
	}
	return hasRepoRight || strings.Contains(q.Scope, ",")
}

func ProtectedPath(path string) bool {
	prod := Setting("MANDARIN_PROD_ROOT", "/srv/projects/production")
	return path == prod || strings.HasPrefix(path, prod+"/") || strings.HasPrefix(prod, path+"/")
}

// Check components in order, without resolving a symlink to another tree.
func CheckPath(path string) error {
	current := "/"
	for _, part := range strings.Split(strings.TrimPrefix(path, "/"), "/") {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("scope must exist and contain no symbolic links")
		}
	}
	return nil
}

// Git may store absolute or relative paths. Only read small, regular metadata
// files. The caller checks the parent directories before reading any marker.
func gitPointer(file, prefix string) string {
	info, err := os.Lstat(file)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 4096 {
		return ""
	}
	data, err := os.ReadFile(file)
	value, ok := strings.CutPrefix(strings.TrimRight(string(data), "\r\n"), prefix)
	if err != nil || !ok || value == "" || strings.ContainsAny(value, "\r\n\x00") {
		return ""
	}
	if filepath.IsAbs(value) {
		return filepath.Clean(value)
	}
	return filepath.Join(filepath.Dir(file), value)
}

// CheckTaskRoot accepts a direct checkout or a registration under the main
// checkout's .git/worktrees. Never follow a pointer into an arbitrary repo.
func CheckTaskRoot(root string) error {
	if !strings.HasPrefix(root, Workspace()+"/") || filepath.Clean(root) != root || ProtectedPath(root) || strings.Contains(root+"/", "/.git/") {
		return errors.New("task root outside the DEV workspace")
	}
	if err := CheckPath(root); err != nil {
		return err
	}
	marker := filepath.Join(root, ".git")
	if filepath.Dir(root) == Workspace() {
		if info, err := os.Lstat(marker); err == nil && info.IsDir() {
			return nil
		}
	}
	admin := gitPointer(marker, "gitdir: ")
	common := filepath.Dir(filepath.Dir(admin))
	repo := filepath.Dir(common)
	if filepath.Dir(repo) != Workspace() || ProtectedPath(repo) || strings.HasPrefix(filepath.Base(repo), ".") ||
		filepath.Base(common) != ".git" || filepath.Base(filepath.Dir(admin)) != "worktrees" {
		return errors.New("expected a linked worktree of a DEV repository")
	}
	if err := CheckPath(admin); err != nil {
		return err
	}
	head, err := os.Lstat(filepath.Join(admin, "HEAD"))
	if err != nil || !head.Mode().IsRegular() || gitPointer(filepath.Join(admin, "gitdir"), "") != marker ||
		gitPointer(filepath.Join(admin, "commondir"), "") != common {
		return errors.New("worktree registration does not match its root")
	}
	return nil
}
