package protocol

import "testing"

func TestMessageLabel(t *testing.T) {
	m := Message{ID: "msg-example", Label: MessageLabel(Antigravity, "Тема\nработы\u202e"), Text: "Ответ"}
	text := MessageBody(m.Label, m.Text)
	if text != "🍊 от Antigravity · Тема работы\nОтвет" {
		t.Fatal("unexpected message body")
	}
	if MessageLabel(DeepSeek, "") != "🍊 от DeepSeek" || MessageLabel(Codex, "Обзор") != "🍊 от Codex · Обзор" {
		t.Fatal("wrong sender")
	}
	t.Setenv("MANDARIN_NODE", "hub")
	t.Setenv("MANDARIN_NODE_LABEL", "")
	t.Setenv("MANDARIN_REMOTE_NODES", "edge:mandarin-edge:Edge")
	if MessageLabelForNode(Antigravity, "hub", "Обзор") != "🍊 от Antigravity · Обзор" {
		t.Fatal("local node without label should keep legacy signature")
	}
	if MessageLabelForNode(Antigravity, "edge", "Обзор") != "🍊 от Antigravity · Edge · Обзор" {
		t.Fatal("remote node label missing")
	}
	if MessageLabelForNode(Codex, "edge", "") != "🍊 от Codex · Edge" {
		t.Fatal("remote node label without title missing")
	}
}
