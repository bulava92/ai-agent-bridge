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

func TestSplitConsent(t *testing.T) {
	q := Request{Rights: TaskEdit, Approval: "Да", Chat: "owner", Split: 2}
	question := "Разделить задачу на два дополнительных чата?"
	if v := VerifyReply(q, "Да", question, "turn", 123); v.Question != question || v.Instruction != "turn" {
		t.Fatal(v)
	}
	for _, bad := range []string{"Разделить на три чата?", "Внести изменения?", "Создать 12 чатов?", "Создать 2 чатбота?", "Открыть 2 чата? И ещё один?"} {
		if v := VerifyReply(q, "Да", bad, "turn", 123); v.Error == "" {
			t.Fatal(bad)
		}
	}
	q.Split = 0
	if v := VerifyReply(q, "Да", question, "turn", 123); v.Error == "" {
		t.Fatal("split consent reused for ordinary task")
	}
}
