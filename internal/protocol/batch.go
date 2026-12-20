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
var splitCount = regexp.MustCompile(`(?i)(?:^|[^\pL\pN])([0-9]+|один|два|двух|три|тр[её]х|one|two|three)(?:\s+(?:доп\.?|(?:дополнительн|отдельн|нов)(?:ых|ые)|additional|new|extra))*\s+(чат[\pL\pN]*|chat[\pL\pN]*)`)

func ConfirmsSplit(text string, n int) bool {
	return matchesSplit(text, n, false)
}

// A direct assignment need not mention the implementation detail of how
// many chats to use. Explicit limits must still agree with the plan.
func AllowsSplit(text string, n int) bool {
	return matchesSplit(text, n, true)
}

func matchesSplit(text string, n int, unspecified bool) bool {
	found := false
	for _, m := range splitCount.FindAllStringSubmatch(text, -1) {
		switch strings.ToLower(m[2]) {
		case "чат", "чата", "чатов", "чатах", "chat", "chats":
		default:
			continue
		}
		switch strings.ToLower(m[1]) {
		case "2", "два", "двух", "two":
			if n != 2 {
				return false
			}
		case "3", "три", "трех", "трёх", "three":
			if n != 3 {
				return false
			}
		default:
			return false
		}
		found = true
	}
	return found || unspecified
}
