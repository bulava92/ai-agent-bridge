package client

import (
	"strings"

	"mandarin/internal/protocol"
)

func visible(q protocol.Request, v protocol.View, entries []protocol.Entry) protocol.View {
	switch q.Action {
	case "chat-status":
		return v
	case "result", "watch":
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
	if q.Tail > 0 && (q.Action == "read" || q.Action == "search") {
		size := 0
		start := len(entries)
		for i := len(entries) - 1; i >= 0 && len(entries)-i <= q.Tail; i-- {
			e := entries[i]
			if len(e.Text) > 128000 {
				e.Text = string([]rune(e.Text)[:32000]) + "…"
			}
			if start < len(entries) && size >= 100000 {
				break
			}
			entries[i] = e
			size += len(e.Text)
			start = i
		}
		v.Entries = append(v.Entries, entries[start:]...)
		return v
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
