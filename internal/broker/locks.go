package broker

import (
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"mandarin/internal/protocol"
)

const lockSchema = `
CREATE TABLE IF NOT EXISTS file_locks(
 path TEXT PRIMARY KEY,
 owner TEXT NOT NULL,
 agent TEXT NOT NULL,
 node TEXT NOT NULL DEFAULT '',
 note TEXT NOT NULL DEFAULT '',
 created INTEGER NOT NULL,
 expires INTEGER NOT NULL);`

func cleanLockPaths(raw []string) ([]string, error) {
	if len(raw) > 50 {
		return nil, errors.New("too many paths (max 50)")
	}
	var out []string
	for _, p := range raw {
		if !filepath.IsAbs(p) || strings.ContainsAny(p, "\r\n\x00\x1b") || len(p) > 1024 {
			return nil, errors.New("expected an absolute file or directory path")
		}
		if p = filepath.Clean(p); p == "/" || p == "." {
			return nil, errors.New("refusing to lock root directory")
		}
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out, nil
}

func pathsOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func queryLocks(tx *sql.Tx, where string, args ...any) ([]protocol.FileLock, error) {
	rows, err := tx.Query(`SELECT l.path,l.owner,l.agent,l.node,coalesce(c.name,''),coalesce(t.title,''),l.note,l.created,l.expires
 FROM file_locks l LEFT JOIN chats c ON c.id=l.owner LEFT JOIN titles t ON t.id=l.owner `+where+` ORDER BY l.path`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []protocol.FileLock
	for rows.Next() {
		var l protocol.FileLock
		if err = rows.Scan(&l.Path, &l.Owner, &l.Agent, &l.Node, &l.Name, &l.Title, &l.Note, &l.Created, &l.Expires); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

func lockAction(tx *sql.Tx, who actor, q protocol.Request, now int64) (protocol.Response, error) {
	var r protocol.Response
	paths, err := cleanLockPaths(q.Paths)
	if err != nil {
		return r, err
	}
	if q.Action == "locks" {
		all, err := queryLocks(tx, "WHERE l.expires>?", now)
		if err != nil || len(paths) == 0 {
			r.Locks = all
			return r, err
		}
		r.Locks = slices.DeleteFunc(all, func(l protocol.FileLock) bool {
			return !slices.ContainsFunc(paths, func(p string) bool { return pathsOverlap(l.Path, p) })
		})
		return r, nil
	}
	if _, err = tx.Exec("DELETE FROM file_locks WHERE expires<=?", now); err != nil {
		return r, err
	}
	if q.Action == "unlock" {
		if len(paths) == 0 {
			_, err = tx.Exec("DELETE FROM file_locks WHERE owner=?", q.Chat)
		}
		for _, p := range paths {
			if _, err = tx.Exec("DELETE FROM file_locks WHERE owner=? AND path=?", q.Chat, p); err != nil {
				return r, err
			}
		}
		if err == nil {
			r.Locks, err = queryLocks(tx, "WHERE l.owner=? AND l.expires>?", q.Chat, now)
		}
		return r, err
	}
	if len(paths) == 0 {
		return r, errors.New("expected at least one path to lock")
	}
	if utf8.RuneCountInString(q.Text) > 240 || strings.ContainsAny(q.Text, "\r\n\x00\x1b") {
		return r, errors.New("invalid lock note")
	}
	ttl := q.TTL
	if ttl == 0 {
		ttl = 30
	}
	if ttl < 1 || ttl > 480 {
		return r, errors.New("ttl must be between 1 and 480 minutes")
	}
	other, err := queryLocks(tx, "WHERE l.owner<>? AND l.expires>?", q.Chat, now)
	if err != nil {
		return r, err
	}
	r.Conflicts = slices.DeleteFunc(other, func(l protocol.FileLock) bool {
		return !slices.ContainsFunc(paths, func(p string) bool { return pathsOverlap(p, l.Path) })
	})
	if len(r.Conflicts) > 0 {
		return r, nil
	}
	note, expires := strings.TrimSpace(q.Text), now+int64(ttl)*60
	for _, p := range paths {
		if _, err = tx.Exec(`INSERT INTO file_locks(path,owner,agent,node,note,created,expires) VALUES(?,?,?,?,?,?,?)
 ON CONFLICT(path) DO UPDATE SET agent=excluded.agent,node=excluded.node,note=excluded.note,expires=excluded.expires
 WHERE owner=excluded.owner`, p, q.Chat, who.agent, who.node, note, now, expires); err != nil {
			return r, err
		}
	}
	own, err := queryLocks(tx, "WHERE l.owner=? AND l.expires>?", q.Chat, now)
	r.Locks = slices.DeleteFunc(own, func(l protocol.FileLock) bool { return !slices.Contains(paths, l.Path) })
	return r, err
}
