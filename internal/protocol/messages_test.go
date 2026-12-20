package protocol

import (
	"testing"
)

func TestMessageLabel(t *testing.T) {
	m := Message{ID: "msg-example", Label: MessageLabel(Antigravity, "Тема\nработы\u202e"), Text: "Ответ"}
	text := MessageBody(m.Label, m.Text)
	if text != "🍊 от Antigravity · Тема работы\nОтвет" {
		t.Fatal("unexpected message body")
	}
	if MessageLabel(DeepSeek, "") != "🍊 от DeepSeek" || MessageLabel(Codex, "Обзор") != "🍊 от Codex · Обзор" {
		t.Fatal("wrong sender")
	}
	if VerifyText(Request{Approval: text}, text, "turn", 100).Error == "" {
		t.Fatal("bridge signature accepted")
	}
}
