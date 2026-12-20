package protocol

import (
	"regexp"
	"strings"
)

// The plan contains only work descriptions. Rights, addresses and receipt
// fields are filled by the broker, never inherited from a caller's JSON.
type TaskPart struct {
	Title string
	Scope string
	Task  string
}

type Batch struct {
	ID        string  `json:"batch_id"`
	Key       string  `json:"key"`
	Parent    string  `json:"parent,omitempty"`
	Cancelled bool    `json:"cancelled"`
	Children  []Child `json:"children"`
}

type Child struct {
	Slot  int    `json:"slot"`
	Scope string `json:"scope"`
	Chat  string `json:"chat_id,omitempty"`
	Grant string `json:"grant_id,omitempty"`
	State string `json:"state"`
}

// Count only explicit chat counts. The recipient still checks the intent,
// exact subtask and boundaries before claiming any authority.
var splitCount = regexp.MustCompile(`(?i)(?:^|[^\pL\pN])(2|3|два|двух|три|тр[её]х|two|three)(?:\s+(?:доп\.?|(?:дополнительн|отдельн|нов)(?:ых|ые)|additional|new|extra))*\s+(?:чат(?:а|ов|ах)|chats)(?:$|[^\pL\pN])`)

func ConfirmsSplit(text string, n int) bool {
	m := splitCount.FindStringSubmatch(text)
	if m == nil {
		return false
	}
	switch strings.ToLower(m[1]) {
	case "2", "два", "двух", "two":
		return n == 2
	default:
		return n == 3
	}
}
