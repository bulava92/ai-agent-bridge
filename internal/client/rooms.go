package client

import (
	"errors"
	"flag"
	"io"
	"strconv"

	"mandarin/internal/protocol"
)

var roomUsage = errors.New("mandarin room create NAME UUID... | list | send ROOM_ID (--to UUID | --all) [--reply-to POST_ID] [--key KEY] TEXT | history ROOM_ID [--after SEQ | --last [N]] | leave/close ROOM_ID")

func ParseRoom(q *protocol.Request, args []string) error {
	if len(args) == 0 {
		return roomUsage
	}
	q.Action = "room-" + args[0]
	switch args[0] {
	case "create":
		if len(args) < 3 || len(args) > 7 {
			return roomUsage
		}
		q.Title, q.Members = args[1], args[2:]
	case "list":
		if len(args) != 1 {
			return roomUsage
		}
	case "leave", "close":
		if len(args) != 2 {
			return roomUsage
		}
		q.Target = args[1]
	case "history", "send":
		if len(args) < 2 {
			return roomUsage
		}
		q.Target = args[1]
		if args[0] == "history" {
			switch rest := args[2:]; len(rest) {
			case 0:
			case 1:
				if rest[0] != "--last" {
					return roomUsage
				}
				q.Tail = 40
			case 2:
				switch rest[0] {
				case "--after":
					v, err := strconv.Atoi(rest[1])
					if err != nil || v < 0 {
						return roomUsage
					}
					q.Offset = v
				case "--last":
					v, err := strconv.Atoi(rest[1])
					if err != nil || v < 1 || v > 100 {
						return roomUsage
					}
					q.Tail = v
				default:
					return roomUsage
				}
			default:
				return roomUsage
			}
			return nil
		}
		flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		// Never let a repeated destination silently override the first.
		for name, field := range map[string]*string{"reply-to": &q.Parent, "key": &q.Key, "to": &q.To} {
			flags.Func(name, "", func(value string) error {
				if *field != "" || value == "" {
					return roomUsage
				}
				*field = value
				return nil
			})
		}
		flags.BoolFunc("all", "", func(value string) error {
			if q.All || value != "true" {
				return roomUsage
			}
			q.All = true
			return nil
		})
		if flags.Parse(args[2:]) != nil || flags.NArg() != 1 || q.All == (q.To != "") {
			return roomUsage
		}
		q.Text = flags.Arg(0)
	default:
		return roomUsage
	}
	return nil
}
