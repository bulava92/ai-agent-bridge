package client

import (
	"strings"

	"mandarin/internal/protocol"
)

func visible(q protocol.Request, v protocol.View, entries []protocol.Entry) protocol.View {
	switch q.Action {
	case "cursor":
		v.Next = len(entries)
		return v
	case "grant-result":
		if q.Offset >= len(entries) || entries[q.Offset].Role != "assistant" {
			return v
		}
		entries = entries[q.Offset : q.Offset+1]
		q.Offset = 0
	case "chat-status":
		return v
	case "result", "watch":
		if q.Action == "watch" && q.Key != "" {
			if q.Offset >= len(entries) || v.State != "idle" {
				return v
			}
			// finish marks the start of the remaining turn, not the answer.
			// Never select a reply to a new input while waiting for the final.
			// All finish cursors in this uninterrupted run resolve to the
			// same answer, even if an intermediate update separates them.
			v.ReportStart = len(entries)
			for v.ReportStart > 0 && entries[v.ReportStart-1].Role == "assistant" {
				v.ReportStart--
			}
			if q.Offset < v.ReportStart {
				v.State = "interrupted"
				return v
			}
			v.Next = len(entries)
			q.Offset = 0
		}
		if v.State == "idle" && len(entries) > 0 && entries[len(entries)-1].Role == "assistant" {
			entries = entries[len(entries)-1:]
		} else {
			return v
		}
	case "search":
		needle := strings.ToLower(q.Text)
		matches := entries[:0]
		for _, e := range entries {
			if strings.Contains(strings.ToLower(e.Text), needle) {
				matches = append(matches, e)
			}
		}
		entries = matches
	}
	if q.Offset >= len(entries) {
		return v
	}
	size := 0
	for i, e := range entries[q.Offset:] {
		if i >= 40 || size >= 100000 {
			v.Next = q.Offset + i
			break
		}
		if len(e.Text) > 128000 {
			e.Text = string([]rune(e.Text)[:32000]) + "…"
		}
		v.Entries = append(v.Entries, e)
		size += len(e.Text)
	}
	return v
}

func completionState(child string, v protocol.View) string {
	if v.Error != "" || v.ID != child {
		return ""
	}
	switch v.State {
	case "idle":
		if len(v.Entries) == 1 && v.Entries[0].Role == "assistant" && v.Entries[0].Text != "" {
			return "ready"
		}
	case "failed", "interrupted":
		return v.State
	}
	return ""
}
