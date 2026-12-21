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

type actor struct {
	agent string
	node  string
}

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

func resolveCaller(ident protocol.PeerIdentity, q protocol.Request) (actor, error) {
	who := actor{agent: ident.Agent, node: ident.Node}
	if !ident.Remote {
		return who, nil
	}
	switch q.Action {
	case "serve", "codex-worker", "deepseek-worker":
		return actor{}, fmt.Errorf("command not allowed from remote node")
	case "health", "list", "locks":
		if q.Agent != "" && !protocol.ValidAgent(q.Agent) {
			return actor{}, fmt.Errorf("invalid client agent")
		}
		who.agent = q.Agent
		return who, nil
	default:
		if !protocol.ValidAgent(q.Agent) {
			return actor{}, fmt.Errorf("specify client agent session for remote node")
		}
		who.agent = q.Agent
		return who, nil
	}
}

func serveConn(c *net.UnixConn, db *sql.DB, peers map[uint32]protocol.PeerIdentity, p *pending) {
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	id, err := peer(c)
	if err != nil {
		return
	}
	ident, ok := peers[id]
	if !ok {
		return
	}
	var q protocol.Request
	if err = json.NewDecoder(io.LimitReader(c, 2<<20)).Decode(&q); err != nil {
		return
	}
	var r protocol.Response
	who, err := resolveCaller(ident, q)
	if err != nil {
		json.NewEncoder(c).Encode(protocol.Response{Error: err.Error()})
		return
	}
	switch q.Action {
	case "complete":
		err = p.complete(who, q)
	case "create":
		c.SetDeadline(time.Now().Add(77 * time.Second))
		r, err = p.query(db, who, q)
	case "share", "revoke", "chat-status", "read", "search", "result":
		c.SetDeadline(time.Now().Add(42 * time.Second))
		r, err = p.query(db, who, q)
	case "archive", "restore":
		c.SetDeadline(time.Now().Add(42 * time.Second))
		r, err = p.archive(db, who, q, time.Now().Unix())
	case "take":
		r.Task = p.poll(who, q.Project)
		if r.Task == nil {
			r, err = handle(db, who, q, time.Now().Unix())
			if err == nil && r.Message.ID == "" {
				r.Refresh = p.refreshIDs(db, who, q.Project)
			}
		}
	default:
		r, err = handle(db, who, q, time.Now().Unix())
	}
	if err != nil {
		r = protocol.Response{Error: err.Error()}
	}
	json.NewEncoder(c).Encode(r)
}

func Serve() error {
	peers := protocol.PeerIdentities()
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
		go serveConn(c, db, peers, p)
	}
}
