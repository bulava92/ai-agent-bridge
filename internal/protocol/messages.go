package protocol

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

func CleanTitle(title string) string {
	title = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.In(r, unicode.Bidi_Control) {
			return ' '
		}
		return r
	}, title)
	return strings.Join(strings.Fields(title), " ")
}

func signature(agent string) string {
	name := map[string]string{Codex: "Codex", Antigravity: "Antigravity", DeepSeek: "DeepSeek"}[agent]
	return "🍊 от " + Setting("MANDARIN_"+strings.ToUpper(agent)+"_LABEL", name)
}

func MessageLabel(agent, title string) string {
	name := signature(agent)
	title = CleanTitle(title)
	if title == "" {
		return name
	}
	if runes := []rune(title); len(runes) > 108 {
		title = string(runes[:107]) + "…"
	}
	return name + " · " + title
}

func Fingerprint(text string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(text)))
}

func MessageBody(label, text string) string {
	return label + "\n" + text
}

// In a user turn the bridge always puts its signature on the first line.
// Antigravity can wrap the same signature inside a system notification.
func IncomingMessage(body string, system bool) bool {
	lower := strings.ToLower(body)
	if strings.Contains(lower, "[mandarin") || strings.Contains(lower, "-bridge id=") || strings.Contains(lower, "[message]") {
		return true
	}
	first, _, _ := strings.Cut(strings.TrimSpace(lower), "\n")
	first = strings.TrimSpace(first)
	for _, agent := range []string{Codex, Antigravity, DeepSeek} {
		label := strings.ToLower(signature(agent))
		if first == label || strings.HasPrefix(first, label+" · ") || (system && strings.Contains(lower, label)) {
			return true
		}
	}
	return false
}

func VerifyText(q Request, body, key string, at int64) View {
	body = strings.TrimSpace(body)
	if body == "" || body != q.Approval || IncomingMessage(body, false) || strings.HasPrefix(body, "<") || strings.HasPrefix(body, "# AGENTS.md") {
		return View{Error: ErrNoApproval.Error()}
	}
	return View{ID: q.Chat, Instruction: key, At: at}
}

// VerifyReply takes the preceding question only from the local transcript.
// The same user input retains its original identity for one-shot accounting.
func VerifyReply(q Request, body, question, key string, at int64) View {
	v := VerifyText(q, body, key, at)
	if v.Error != "" {
		return v
	}
	switch strings.ToLower(strings.Trim(strings.TrimSpace(body), " .,!🍊")) {
	case "да", "выдай", "давай", "разрешаю", "подтверждаю", "yes":
		question = strings.TrimSpace(question)
		lower := strings.ToLower(question)
		review := q.Rights == "review" && (strings.Contains(lower, "ревью") || strings.Contains(lower, "review"))
		split := q.Rights == TaskEdit && q.Split >= 2 && q.Split <= 3 && ConfirmsSplit(question, q.Split)
		if (!review && !split) || utf8.RuneCountInString(question) > 800 ||
			!strings.HasSuffix(question, "?") || strings.Count(question, "?") != 1 ||
			strings.ContainsAny(question, "\r\n\x00\x1b") || IncomingMessage(question, false) ||
			strings.Contains(lower, "ответ пользователя:") {
			return View{Error: ErrNoApproval.Error()}
		}
		v.Question = question
	}
	return v
}
