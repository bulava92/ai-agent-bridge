package protocol

import (
	"strings"
	"unicode"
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
	return MessageLabelForNode(agent, LocalNode(), title)
}

func MessageLabelForNode(agent, node, title string) string {
	name := signature(agent)
	if nodeLabel := CleanTitle(NodeLabel(node)); nodeLabel != "" {
		name += " · " + nodeLabel
	}
	title = CleanTitle(title)
	if title == "" {
		return name
	}
	if runes := []rune(title); len(runes) > 108 {
		title = string(runes[:107]) + "…"
	}
	return name + " · " + title
}

func MessageBody(label, text string) string {
	return label + "\n" + text
}
