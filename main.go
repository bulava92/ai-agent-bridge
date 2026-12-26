package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"mandarin/internal/broker"
	"mandarin/internal/client"
	"mandarin/internal/protocol"
)

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("mandarin room create/list/send/history/leave/close | health | register [name] | list [--archived] | archive/restore UUID | send UUID text | reply ID text | inbox | status ID | lock [--ttl MIN] [--note TEXT] PATH... | unlock [PATH...] | locks [PATH...] | share/revoke/chat-status/result UUID | read UUID [offset | --last [N]] | search UUID phrase [offset | --last [N]] | create [--model MODEL] [--effort LEVEL] reference-UUID title prompt | db prune | db reset --yes")
	}
	if err := protocol.LoadConfig(); err != nil {
		return err
	}
	peer := protocol.LocalPeer()
	agent := peer.Agent
	if peer.Remote {
		agent = strings.TrimSpace(os.Getenv("MANDARIN_AGENT"))
		if agent != "" && !protocol.ValidAgent(agent) {
			return errors.New("invalid MANDARIN_AGENT")
		}
		if agent == "" {
			var detected []string
			if os.Getenv("CODEX_THREAD_ID") != "" {
				detected = append(detected, protocol.Codex)
			}
			if os.Getenv("MANDARIN_DEEPSEEK_SESSION_ID") != "" {
				detected = append(detected, protocol.DeepSeek)
			}
			if os.Getenv("ANTIGRAVITY_CONVERSATION_ID") != "" {
				detected = append(detected, protocol.Antigravity)
			}
			if len(detected) > 1 {
				return errors.New("ambiguous client session; set MANDARIN_AGENT")
			}
			if len(detected) == 1 {
				agent = detected[0]
			}
		}
	}
	q := protocol.Request{Action: args[0], Agent: agent, Project: "-"}
	switch agent {
	case protocol.Codex:
		q.Chat = os.Getenv("CODEX_THREAD_ID")
	case protocol.DeepSeek:
		q.Chat = os.Getenv("MANDARIN_DEEPSEEK_SESSION_ID")
	case protocol.Antigravity:
		q.Chat = os.Getenv("ANTIGRAVITY_CONVERSATION_ID")
		if p := os.Getenv("ANTIGRAVITY_PROJECT_ID"); p != "" {
			q.Project = p
		}
	}
	if q.Action == "create" {
		var err error
		args, err = client.CreateArgs(args, &q)
		if err != nil {
			return err
		}
	}
	register := false
	switch q.Action {
	case "room":
		if err := client.ParseRoom(&q, args[1:]); err != nil {
			return err
		}
		register = true
	case "archive", "restore", "share", "revoke", "create", "chat-status", "read", "search", "result":
		register = true
		n := 2
		switch q.Action {
		case "search":
			n = 3
		case "create":
			n = 4
		}
		if (q.Action == "search" || q.Action == "read") && len(args) > n {
			if args[n] == "--last" && (len(args) == n+1 || len(args) == n+2) {
				q.Tail = 40
				if len(args) == n+2 {
					tail, e := strconv.Atoi(args[n+1])
					if e != nil || tail < 1 || tail > 100 {
						return errors.New("expected --last count in 1..100")
					}
					q.Tail = tail
				}
				args = args[:n]
			} else if len(args) == n+1 {
				offset, e := strconv.Atoi(args[n])
				if e != nil || offset < 0 {
					return errors.New("expected a nonnegative offset")
				}
				q.Offset = offset
				args = args[:n]
			}
		}
		if len(args) != n || !protocol.UUID.MatchString(args[1]) {
			return errors.New("expected chat UUID and command arguments")
		}
		q.Target = args[1]
		if n >= 3 {
			q.Text = args[n-1]
		}
		if n == 4 {
			q.Title = args[2]
		}
	case "serve":
		if peer.Remote {
			return errors.New("serve cannot run from a remote node")
		}
		return broker.Serve()
	case "db":
		if peer.Remote {
			return errors.New("db commands cannot run from a remote node")
		}
		if len(args) < 2 {
			return errors.New("usage: mandarin db prune | mandarin db reset --yes")
		}
		switch args[1] {
		case "prune":
			if len(args) != 2 {
				return errors.New("usage: mandarin db prune")
			}
			if err := broker.PruneDB(); err != nil {
				return err
			}
			fmt.Println("ok")
			return nil
		case "reset":
			if len(args) != 3 || args[2] != "--yes" {
				return errors.New("refusing to reset database without --yes (usage: mandarin db reset --yes)")
			}
			if err := broker.ResetDB(); err != nil {
				return err
			}
			fmt.Println("ok")
			return nil
		default:
			return errors.New("usage: mandarin db prune | mandarin db reset --yes")
		}
	case "remote-stream":
		if len(args) != 1 {
			return errors.New("usage: mandarin remote-stream")
		}
		if !peer.Remote {
			return errors.New("remote-stream is for configured remote nodes")
		}
		return client.StreamRemote(os.Stdin, os.Stdout, client.Exchange, time.Sleep)
	case "deepseek-worker":
		if peer.Remote || peer.Agent != protocol.DeepSeek {
			return errors.New("run deepseek-worker as the configured DeepSeek user")
		}
		return client.DeepSeekWorker()
	case "codex-worker":
		if peer.Remote || peer.Agent != protocol.Codex {
			return errors.New("run codex-worker as the configured Codex user")
		}
		client.CodexWorker()
	case "list":
		if len(args) > 1 {
			if len(args) != 2 || args[1] != "--archived" {
				return errors.New("usage: mandarin list [--archived]")
			}
			q.Archived = true
		}
	case "lock", "unlock", "locks":
		register = q.Action != "locks"
		rest := args[1:]
		for q.Action == "lock" && len(rest) > 0 && strings.HasPrefix(rest[0], "--") {
			if len(rest) < 2 {
				return fmt.Errorf("missing value for %s", rest[0])
			}
			switch rest[0] {
			case "--ttl":
				ttl, e := strconv.Atoi(rest[1])
				if e != nil || ttl < 1 || ttl > 480 {
					return errors.New("ttl must be 1..480 minutes")
				}
				q.TTL = ttl
			case "--note":
				q.Text = rest[1]
			default:
				return fmt.Errorf("unknown flag %s", rest[0])
			}
			rest = rest[2:]
		}
		if q.Action == "lock" && len(rest) == 0 {
			return errors.New("usage: mandarin lock [--ttl MIN] [--note TEXT] PATH...")
		}
		for _, p := range rest {
			abs, e := filepath.Abs(p)
			if e != nil {
				return e
			}
			q.Paths = append(q.Paths, abs)
		}
	case "health", "inbox", "origin":
	case "register":
		q.Text = strings.Join(args[1:], " ")
	case "send", "reply", "status", "take", "ack", "fail":
		if len(args) < 2 {
			return errors.New("missing recipient or ID")
		}
		q.Target = args[1]
		q.Text = strings.Join(args[2:], " ")
		if q.Action == "take" {
			if peer.Remote {
				return errors.New("use remote-stream for remote workers")
			}
			q.Project = args[1]
		}
	default:
		return errors.New("unknown command")
	}
	if register || q.Action == "send" || q.Action == "reply" || q.Action == "inbox" || q.Action == "origin" {
		if _, err := client.Call(protocol.Request{Action: "register", Agent: q.Agent, Chat: q.Chat, Project: q.Project}); err != nil {
			return err
		}
	}
	r, err := client.Call(q)
	if err != nil {
		return err
	}
	if r.RetryAfter > 0 {
		return fmt.Errorf(`{"error":"room limit reached","retry_after":%d}`, r.RetryAfter)
	}
	if r.Hint != "" {
		fmt.Fprintln(os.Stderr, "hint:", r.Hint)
	}
	enc := json.NewEncoder(os.Stdout)
	if r.View != nil {
		return enc.Encode(r.View)
	}
	switch q.Action {
	case "room-create", "room-close", "room-leave":
		return enc.Encode(r.Room)
	case "room-send":
		return enc.Encode(r.Post)
	case "room-history":
		return enc.Encode(r.History)
	case "room-list":
		if r.Rooms == nil {
			r.Rooms = []protocol.Room{}
		}
		return enc.Encode(r.Rooms)
	case "locks", "unlock":
		if r.Locks == nil {
			r.Locks = []protocol.FileLock{}
		}
		return enc.Encode(r.Locks)
	case "lock":
		if len(r.Conflicts) > 0 {
			_ = enc.Encode(struct {
				Locked    bool                `json:"locked"`
				Conflicts []protocol.FileLock `json:"conflicts"`
			}{false, r.Conflicts})
			return errors.New("file lock conflict")
		}
		if r.Locks == nil {
			r.Locks = []protocol.FileLock{}
		}
		return enc.Encode(struct {
			Locked bool                `json:"locked"`
			Locks  []protocol.FileLock `json:"locks"`
		}{true, r.Locks})
	case "list":
		if r.Chats == nil {
			r.Chats = []protocol.Chat{}
		}
		return enc.Encode(r.Chats)
	case "inbox":
		if r.Inbox == nil {
			r.Inbox = []protocol.Message{}
		}
		return enc.Encode(r.Inbox)
	case "status", "send", "reply", "take", "origin":
		if q.Action != "take" {
			r.Message.Text = ""
		}
		return enc.Encode(r.Message)
	case "register":
		fmt.Println(q.Chat)
	default:
		fmt.Println("ok")
	}
	return nil
}

func main() {
	log.SetFlags(0)
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}
