package broker

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"time"

	"golang.org/x/sys/unix"

	"mandarin/internal/protocol"
)

func peer(c *net.UnixConn) (uint32, error) {
	raw, err := c.SyscallConn()
	if err != nil {
		return 0, err
	}
	var cred *unix.Ucred
	var sockErr error
	if err = raw.Control(func(fd uintptr) {
		cred, sockErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return 0, err
	}
	if sockErr != nil {
		return 0, sockErr
	}
	return cred.Uid, nil
}

func serveConn(c *net.UnixConn, db *sql.DB, agents map[uint32]string, p *pending) {
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	id, err := peer(c)
	if err != nil || agents[id] == "" {
		return
	}
	var q protocol.Request
	if err = json.NewDecoder(io.LimitReader(c, 2<<20)).Decode(&q); err != nil {
		return
	}
	var r protocol.Response
	agent := agents[id]
	switch q.Action {
	case "claim", "check":
		c.SetDeadline(time.Now().Add(42 * time.Second))
		r, err = p.checkScope(db, agent, q)
	case "create-task":
		c.SetDeadline(time.Now().Add(395 * time.Second))
		r, err = p.createBatch(db, agent, q)
	case "create-review":
		c.SetDeadline(time.Now().Add(147 * time.Second))
		r, err = p.delegate(db, agent, q)
	case "preflight", "delegate":
		c.SetDeadline(time.Now().Add(77 * time.Second))
		r, err = p.delegate(db, agent, q)
	case "complete":
		err = p.complete(agent, q)
	case "create":
		c.SetDeadline(time.Now().Add(77 * time.Second))
		r, err = p.query(db, agent, q)
	case "share", "revoke", "chat-status", "read", "search", "result":
		c.SetDeadline(time.Now().Add(42 * time.Second))
		r, err = p.query(db, agent, q)
	case "take":
		r.Task = p.poll(agent, q.Project)
		if r.Task == nil {
			r, err = handle(db, agent, q, time.Now().Unix())
			if err == nil && r.Message.ID == "" {
				r.Refresh = p.refreshIDs(db, agent, q.Project)
			}
		}
	default:
		r, err = handle(db, agent, q, time.Now().Unix())
	}
	if err != nil {
		r = protocol.Response{Error: err.Error()}
	}
	json.NewEncoder(c).Encode(r)
}

func Serve() error {
	agents := protocol.Platforms()
	db, err := openDB(protocol.Setting("MANDARIN_DB", "/var/lib/mandarin/bridge.sqlite"))
	if err != nil {
		return err
	}
	defer db.Close()
	if err = expire(db, time.Now()); err != nil {
		return err
	}
	if info, e := os.Lstat(protocol.SocketPath()); e == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("refusing to replace a non-socket at MANDARIN_SOCKET")
		}
		if err = os.Remove(protocol.SocketPath()); err != nil {
			return err
		}
	} else if !os.IsNotExist(e) {
		return e
	}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: protocol.SocketPath(), Net: "unix"})
	if err != nil {
		return err
	}
	defer l.Close()
	if err = os.Chmod(protocol.SocketPath(), 0660); err != nil {
		return err
	}
	go func() {
		for now := range time.Tick(time.Minute) {
			if e := expire(db, now); e != nil {
				log.Print(e)
			}
		}
	}()
	p := &pending{tasks: make(map[string]*task), refresh: make(map[string]time.Time)}
	for {
		c, e := l.AcceptUnix()
		if e != nil {
			return e
		}
		go serveConn(c, db, agents, p)
	}
}
