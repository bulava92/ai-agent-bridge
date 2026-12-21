package client

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"mandarin/internal/protocol"
)

func TestStreamRemoteBasicAndInvalidJSON(t *testing.T) {
	input := strings.Join([]string{
		`{"Action":"health"}`,
		`not-json`,
		`{"Action":"take","Agent":"antigravity","Project":"p1"}`,
	}, "\n") + "\n"
	var out bytes.Buffer
	calls := 0
	err := StreamRemote(strings.NewReader(input), &out, func(q protocol.Request) (protocol.Response, error) {
		calls++
		if q.Action == "take" {
			return protocol.Response{Task: &protocol.Request{Action: "read", Key: "k1"}}, nil
		}
		return protocol.Response{}, nil
	}, func(time.Duration) {})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("expected 2 broker calls, got %d", calls)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 responses, got %d: %q", len(lines), out.String())
	}
	var r1, r2, r3 protocol.Response
	_ = json.Unmarshal([]byte(lines[0]), &r1)
	_ = json.Unmarshal([]byte(lines[1]), &r2)
	_ = json.Unmarshal([]byte(lines[2]), &r3)
	if r1.Error != "" || r2.Error == "" || r3.Task == nil || r3.Task.Key != "k1" {
		t.Fatalf("unexpected responses: %+v | %+v | %+v", r1, r2, r3)
	}
}

func TestStreamRemoteTakeLongPoll(t *testing.T) {
	input := `{"Action":"take","Agent":"antigravity","Project":"p1","WaitSec":2}` + "\n"
	var out bytes.Buffer
	calls := 0
	sleeps := 0
	err := StreamRemote(strings.NewReader(input), &out, func(q protocol.Request) (protocol.Response, error) {
		if q.WaitSec != 0 {
			t.Fatal("WaitSec must be stripped before calling broker")
		}
		calls++
		if calls == 3 {
			return protocol.Response{Message: protocol.Message{ID: "msg-1", To: "c1", Text: "hi"}}, nil
		}
		return protocol.Response{}, nil
	}, func(d time.Duration) {
		if d <= 0 || d > pollInterval {
			t.Fatalf("unexpected sleep duration %v", d)
		}
		sleeps++
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 3 || sleeps != 2 {
		t.Fatalf("expected 3 calls and 2 sleeps, got calls=%d sleeps=%d", calls, sleeps)
	}
	var r protocol.Response
	if err = json.Unmarshal(out.Bytes(), &r); err != nil || r.Message.ID != "msg-1" {
		t.Fatalf("unexpected response: %+v err=%v", r, err)
	}
}
