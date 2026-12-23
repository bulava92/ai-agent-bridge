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
		flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		if args[0] == "history" {
			hasAfter := false
			rest := args[2:]
			for i := 0; i < len(rest); i++ {
				switch rest[i] {
				case "--after":
					if hasAfter || q.Tail > 0 || i+1 >= len(rest) {
						return roomUsage
					}
					v, err := strconv.Atoi(rest[i+1])
					if err != nil || v < 0 {
						return roomUsage
					}
					q.Offset = v
					hasAfter = true
					i++
				case "--last":
					if hasAfter || q.Tail > 0 {
						return roomUsage
					}
					if i+1 < len(rest) && len(rest[i+1]) > 0 && rest[i+1][0] != '-' {
						v, err := strconv.Atoi(rest[i+1])
						if err != nil || v < 1 || v > 100 {
							return roomUsage
						}
						q.Tail = v
						i++
					} else {
						q.Tail = 40
					}
				default:
					return roomUsage
				}
			}
			return nil
		}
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
