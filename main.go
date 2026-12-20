package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"

	"mandarin/internal/broker"
	"mandarin/internal/client"
	"mandarin/internal/protocol"
)

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("mandarin room create/list/send/history/leave/close | health | register [name] | list [--archived] | archive/restore UUID | send UUID text | reply ID text | inbox | status ID | share/revoke/chat-status/result UUID | read UUID [offset] | search UUID phrase [offset] | create [--model MODEL] reference-UUID title prompt | create --review [--model MODEL] reference-UUID title scope task < approval | create --task-edit --key KEY [--parent ID] [--model MODEL] UUID title scope task ... | batch KEY | batch --parent ID | preflight UUID rights path task [files...] | delegate UUID rights path task < approval | grants | grant/cancel/finish ID | result ID | claim ID rights path task | check ID file...")
	}
	if err := protocol.LoadConfig(); err != nil {
		return err
	}
	q := protocol.Request{Action: args[0], Project: "-"}
	switch protocol.LocalAgent() {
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
	case "create-task":
		if len(q.Parts) == 0 {
			return errors.New("use create --task-edit")
		}
		register = true
	case "batch":
		if len(args) == 3 && args[1] == "--parent" && args[2] != "" {
			q.Parent = args[2]
		} else if len(args) == 2 && args[1] != "--parent" {
			q.Key = args[1]
		} else {
			return errors.New("expected batch KEY or batch --parent ID")
		}
	case "room":
		if err := client.ParseRoom(&q, args[1:]); err != nil {
			return err
		}
		register = true
	case "preflight", "delegate", "create-review", "claim":
		if len(args) < 5 || (len(args) > 5 && q.Action != "preflight") {
			return errors.New("expected destination or ID, rights, absolute path and one task")
		}
		register = true
		q.Target, q.Rights, q.Scope, q.Text = args[1], args[2], args[3], args[4]
		if q.Action != "claim" && !protocol.UUID.MatchString(q.Target) {
			return errors.New("expected a recipient UUID")
		}
		if q.Action == "preflight" {
			q.Paths = args[5:]
		}
	case "check":
		if len(args) < 3 {
			return errors.New("expected task ID and absolute file paths")
		}
		q.Target, q.Paths = args[1], args[2:]
	case "grant", "cancel", "finish":
		if len(args) != 2 {
			return errors.New("expected message ID")
		}
		q.Target = args[1]

	case "archive", "restore", "share", "revoke", "create", "chat-status", "read", "search", "result":
		register = true
		n := 2
		switch q.Action {
		case "search":
			n = 3
		case "create":
			n = 4
		}
		if len(args) == n+1 && (q.Action == "search" || q.Action == "read") {
			offset, e := strconv.Atoi(args[n])
			if e != nil || offset < 0 {
				return errors.New("expected a nonnegative offset")
			}
			q.Offset = offset
			args = args[:n]
		}
		if len(args) != n || !(protocol.UUID.MatchString(args[1]) || q.Action == "result" && strings.HasPrefix(args[1], "msg-")) {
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
		return broker.Serve()
	case "deepseek-worker":
		if protocol.LocalAgent() != protocol.DeepSeek {
			return errors.New("run deepseek-worker as the configured DeepSeek user")
		}
		return client.DeepSeekWorker()
	case "codex-worker":
		if protocol.LocalAgent() != protocol.Codex {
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
	case "grants":
		register = true
		if len(args) != 1 {
			return errors.New("usage: mandarin grants")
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
			q.Project = args[1]
		}
	default:
		return errors.New("unknown command")
	}
	if q.Action == "delegate" || q.Action == "create-review" || (q.Action == "create-task" && q.Parent == "") {
		input, e := io.ReadAll(io.LimitReader(os.Stdin, 8193))
		if e != nil || len(input) > 8192 {
			return protocol.ErrNoApproval
		}
		q.Approval = strings.TrimSpace(string(input))
	}
	if register || q.Action == "send" || q.Action == "reply" || q.Action == "inbox" || q.Action == "origin" {
		if _, err := client.Call(protocol.Request{Action: "register", Chat: q.Chat, Project: q.Project}); err != nil {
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
	enc := json.NewEncoder(os.Stdout)
	if r.Batch != nil {
		return enc.Encode(r.Batch)
	}
	if r.Grant != nil {
		return enc.Encode(r.Grant)
	}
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
	case "grants":
		if r.Grants == nil {
			r.Grants = []protocol.Grant{}
		}
		return enc.Encode(r.Grants)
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
	case "status", "send", "reply", "take", "delegate", "origin":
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
