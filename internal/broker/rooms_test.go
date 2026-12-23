package broker

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"mandarin/internal/protocol"
)

const otherChat = "33333333-3333-4333-8333-333333333333"
const outsider = "44444444-4444-4444-8444-444444444444"

type roomTest struct {
	t   *testing.T
	db  *sql.DB
	now int64
	id  string
}

func newRoomTest(t *testing.T) *roomTest {
	db, e := openDB(":memory:")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { db.Close() })
	f := &roomTest{t, db, 1000000, ""}
	for _, id := range []string{ownerID, targetID, otherChat, outsider} {
		f.run(id, protocol.Request{Action: "register", Project: id})
	}
	f.id = f.run(ownerID, protocol.Request{Action: "room-create", Title: "Review", Members: []string{targetID, otherChat}}).Room.ID
	return f
}
func (f *roomTest) call(chat string, q protocol.Request) (protocol.Response, error) {
	q.Chat = chat
	if q.Target == "" {
		q.Target = f.id
	}
	agent := protocol.Codex
	if chat == targetID {
		agent = protocol.DeepSeek
	}
	return handle(f.db, local(agent), q, f.now)
}
func (f *roomTest) run(chat string, q protocol.Request) protocol.Response {
	f.t.Helper()
	r, e := f.call(chat, q)
	if e != nil {
		f.t.Fatal(q.Action, e)
	}
	return r
}
func (f *roomTest) deny(chat string, q protocol.Request) {
	f.t.Helper()
	if _, e := f.call(chat, q); e == nil {
		f.t.Fatal("allowed", q.Action)
	}
}

func TestRooms(t *testing.T) {
	f := newRoomTest(t)
	f.deny(ownerID, protocol.Request{Action: "room-create", Title: "dup", Members: []string{ownerID}})
	f.deny(ownerID, protocol.Request{Action: "room-create", Title: "dup", Members: []string{otherChat, otherChat}})
	if len(f.run(ownerID, protocol.Request{Action: "room-list"}).Rooms) != 1 {
		t.Fatal("partial creation")
	}
	f.deny(outsider, protocol.Request{Action: "room-history"})
	f.deny(outsider, protocol.Request{Action: "room-send", All: true, Text: "no"})
	f.deny(ownerID, protocol.Request{Action: "room-send", To: outsider, Text: "no"})
	f.deny(targetID, protocol.Request{Action: "room-close"})
	f.deny(ownerID, protocol.Request{Action: "room-leave"})
	send := protocol.Request{Action: "room-send", To: otherChat, Text: "one", Key: "k"}
	one := f.run(ownerID, send).Post
	if len(one.Deliveries) != 1 || one.Seq != 1 || f.run(ownerID, send).Post.ID != one.ID {
		t.Fatal("idempotency")
	}
	send.Text = "changed"
	f.deny(ownerID, send)
	if f.run(targetID, protocol.Request{Action: "take", Project: targetID}).Message.ID != "" {
		t.Fatal("wrong wake")
	}
	two := f.run(ownerID, protocol.Request{Action: "room-send", All: true, Text: "correction", Parent: one.ID}).Post
	if two.Seq != 2 || len(two.Deliveries) != 2 {
		t.Fatal(two)
	}
	for _, id := range []string{otherChat, targetID} {
		take := protocol.Request{Action: "take", Project: id}
		m := f.run(id, take).Message
		if id == otherChat {
			if m.Text != "one" || m.ID != one.Deliveries[id] {
				t.Fatal(m)
			}
			f.run(id, protocol.Request{Action: "ack", Target: m.ID})
			m = f.run(id, take).Message
		}
		if m.Text != "correction" || m.To != id || m.ID != two.Deliveries[id] || m.Label != protocol.MessageLabel(protocol.Codex, fmt.Sprintf("Комната «Review» · %s #2 · %s", f.id[5:11], ownerID[:8])) {
			t.Fatal(m)
		}
		f.run(id, protocol.Request{Action: "ack", Target: m.ID})
		inbox := protocol.Request{Action: "inbox"}
		got := f.run(id, inbox).Inbox[0]
		if got.Kind != "room" || got.PostID != two.ID || got.Parent != one.ID || got.RoomID != f.id || got.Seq != 2 || *got.After != 0 || got.Label != m.Label || got.Text != m.Text {
			t.Fatal(got)
		}
		f.deny(id, protocol.Request{Action: "reply", Target: m.ID, Text: "oops"})
		f.run(id, protocol.Request{Action: "room-history", Offset: 1})
		if *f.run(id, inbox).Inbox[0].After != 0 {
			t.Fatal("skipped a post")
		}
		h := f.run(id, protocol.Request{Action: "room-history"}).History
		if h.Next != 2 || h.More || h.Posts[0].ID != one.ID || *f.run(id, inbox).Inbox[0].After != 2 {
			t.Fatal(h)
		}
	}
	// Private messages remain separate even for the same sender and body.
	if f.run(ownerID, protocol.Request{Action: "send", Target: targetID, Text: "correction"}).Message.ID == two.Deliveries[targetID] {
		t.Fatal("dedup mixed channels")
	}
	second := f.run(ownerID, protocol.Request{Action: "room-create", Title: "Review", Members: []string{targetID}}).Room
	f.deny(ownerID, protocol.Request{Action: "room-send", Target: second.ID, Parent: two.ID, All: true, Text: "wrong room"})
}

func TestRoomExitAndLimits(t *testing.T) {
	f := newRoomTest(t)
	send := func(i int) protocol.Request {
		return protocol.Request{Action: "room-send", Text: fmt.Sprint(i), All: true}
	}
	for i := range 4 {
		f.run(ownerID, send(i))
	}
	if f.run(ownerID, send(4)).RetryAfter != 60 {
		t.Fatal("minute")
	}
	room2 := f.run(ownerID, protocol.Request{Action: "room-create", Title: "two", Members: []string{targetID}}).Room
	for i := range 2 {
		q := send(i)
		q.Target = room2.ID
		f.run(ownerID, q)
	}
	room3 := f.run(ownerID, protocol.Request{Action: "room-create", Title: "three", Members: []string{otherChat, targetID}}).Room
	q := send(8)
	q.Target = room3.ID
	if f.run(ownerID, q).RetryAfter != 60 || f.run(ownerID, protocol.Request{Action: "room-history", Target: room3.ID}).History.Next != 0 {
		t.Fatal("partial broadcast")
	}
	f.run(ownerID, protocol.Request{Action: "send", Target: targetID, Text: "direct"})
	f.run(otherChat, protocol.Request{Action: "room-leave"})
	f.deny(otherChat, protocol.Request{Action: "room-history"})
	if f.run(otherChat, protocol.Request{Action: "take", Project: otherChat}).Message.ID != "" {
		t.Fatal("delivery after leave")
	}
	for i := 4; i < 12; i++ {
		if i%4 == 0 {
			f.now += 60
		}
		if f.run(ownerID, send(i)).Post.Seq != i+1 {
			t.Fatal("gap")
		}
	}
	if f.run(ownerID, send(12)).RetryAfter != 480 {
		t.Fatal("ten minutes")
	}
	f.run(ownerID, protocol.Request{Action: "room-close"})
	f.deny(ownerID, send(13))
	var n int
	if e := f.db.QueryRow("SELECT count(*) FROM messages WHERE state='queued' AND id IN (SELECT message_id FROM room_mail WHERE room_id=?)", f.id).Scan(&n); e != nil || n != 0 {
		t.Fatal(n, e)
	}
	if err := expire(f.db, time.Unix(f.now+8*86400, 0)); err != nil {
		t.Fatal(err)
	}
	f.deny(ownerID, protocol.Request{Action: "room-history"})
}

func TestRoomPagesAndDepth(t *testing.T) {
	f := newRoomTest(t)
	q := protocol.Request{Action: "room-send", To: targetID, Text: "post"}
	for i := range 43 {
		if i == 12 {
			f.deny(ownerID, q)
			q.Parent = ""
		}
		f.now += 61
		q.Parent = f.run(ownerID, q).Post.ID
		if i >= 12 {
			q.Parent = ""
		}
	}
	h := f.run(targetID, protocol.Request{Action: "room-history"}).History
	if !h.More || h.Next != 40 || len(h.Posts) != 40 {
		t.Fatal("page one")
	}
	h = f.run(targetID, protocol.Request{Action: "room-history", Offset: h.Next}).History
	if h.More || h.Next != 43 || len(h.Posts) != 3 {
		t.Fatal("page two")
	}
	tail := f.run(targetID, protocol.Request{Action: "room-history", Tail: 5}).History
	if tail.More || tail.Next != 43 || len(tail.Posts) != 5 || tail.Posts[0].Seq != 39 || tail.Posts[4].Seq != 43 {
		t.Fatal("room tail")
	}
	f.deny(targetID, protocol.Request{Action: "room-history", Offset: 1, Tail: 5})
	f.deny(targetID, protocol.Request{Action: "room-history", Tail: 101})
}

func TestRoomCreationBudget(t *testing.T) {
	f := newRoomTest(t)
	q := protocol.Request{Action: "room-create", Members: []string{targetID}, Title: "short-lived"}
	for range 4 {
		room := f.run(ownerID, q).Room
		f.run(ownerID, protocol.Request{Action: "room-close", Target: room.ID})
	}
	if err := expire(f.db, time.Unix(f.now+1, 0)); err != nil {
		t.Fatal(err)
	}
	if f.run(ownerID, q).RetryAfter != 600 {
		t.Fatal("room creation limit")
	}
	f.now += 600
	if f.run(ownerID, q).Room == nil {
		t.Fatal("stale creation limit")
	}
}
