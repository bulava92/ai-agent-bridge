package broker

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"mandarin/internal/protocol"
)

// Delivery rows carry the lease, never another copy of the post text.
const roomSchema = `
 CREATE TABLE IF NOT EXISTS rooms(
 id TEXT PRIMARY KEY,name TEXT NOT NULL,creator TEXT NOT NULL,created INTEGER NOT NULL,
 closed INTEGER NOT NULL DEFAULT 0,last_seq INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS room_members(
 room_id TEXT REFERENCES rooms(id) ON DELETE CASCADE,chat_id TEXT REFERENCES chats(id),
 joined_seq INTEGER NOT NULL,seen INTEGER NOT NULL,PRIMARY KEY(room_id,chat_id));
 CREATE TABLE IF NOT EXISTS room_posts(
 id TEXT PRIMARY KEY,room_id TEXT REFERENCES rooms(id) ON DELETE CASCADE,seq INTEGER NOT NULL,
 sender TEXT NOT NULL,recipient TEXT NOT NULL,body TEXT NOT NULL,parent_id TEXT NOT NULL,
 hops INTEGER NOT NULL,created INTEGER NOT NULL,request_key TEXT,UNIQUE(room_id,seq),
 UNIQUE(room_id,sender,request_key));
 CREATE INDEX IF NOT EXISTS room_recent ON room_posts(room_id,created);
 CREATE TABLE IF NOT EXISTS room_deliveries(
 message_id TEXT PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE,
 post_id TEXT NOT NULL REFERENCES room_posts(id) ON DELETE CASCADE,dest TEXT NOT NULL,
 UNIQUE(post_id,dest));
 CREATE INDEX IF NOT EXISTS room_recipient ON room_deliveries(dest);
 CREATE VIEW IF NOT EXISTS room_mail AS SELECT d.message_id,d.dest,p.room_id,p.id AS post_id,p.seq,p.body,p.parent_id,
 m.seen,r.closed FROM room_deliveries d JOIN room_posts p ON p.id=d.post_id
 JOIN rooms r ON r.id=p.room_id LEFT JOIN room_members m ON m.room_id=r.id AND m.chat_id=d.dest;`

func roomAction(tx *sql.Tx, who actor, q protocol.Request, now int64) (r protocol.Response, err error) {
	if err = tx.QueryRow("SELECT 1 FROM directory WHERE id=? AND agent=? AND node=? AND archived=0", q.Chat, who.agent, who.node).Scan(new(int)); err != nil {
		return r, errors.New("inactive chat")
	}
	if q.Action == "room-create" {
		if len(q.Members) < 1 || len(q.Members) > 5 || q.Title == "" || utf8.RuneCountInString(q.Title) > 48 || protocol.CleanTitle(q.Title) != q.Title {
			return r, errors.New("expected a room name (1–48) and 1–5 other active chats")
		}
		var next int64
		if err = tx.QueryRow(`SELECT coalesce((SELECT created+600 FROM rooms WHERE creator=? AND created>?
 ORDER BY created DESC LIMIT 1 OFFSET 4),0)`, q.Chat, now-600).Scan(&next); err != nil {
			return r, err
		}
		if next > now {
			r.RetryAfter = next - now
			return r, nil
		}
		q.Target = "room-" + rand.Text()[:16]
		if _, err = tx.Exec("INSERT INTO rooms(id,name,creator,created) VALUES(?,?,?,?)", q.Target, q.Title, q.Chat, now); err != nil {
			return r, err
		}
		for _, id := range append([]string{q.Chat}, q.Members...) {
			res, e := tx.Exec(`INSERT OR IGNORE INTO room_members SELECT ?,id,0,0 FROM directory WHERE id=? AND archived=0`, q.Target, id)
			if e != nil {
				return r, e
			}
			if n, _ := res.RowsAffected(); n != 1 {
				return r, errors.New("expected distinct active chats")
			}
		}
	}
	query := `SELECT r.id,r.name,r.creator,r.closed,r.last_seq,m.joined_seq,m.seen FROM rooms r JOIN room_members m ON m.room_id=r.id WHERE m.chat_id=?`
	if q.Action == "room-list" {
		rows, e := tx.Query(query+" ORDER BY r.closed,r.created DESC,r.id", q.Chat)
		if e != nil {
			return r, e
		}
		defer rows.Close()
		for rows.Next() {
			var room protocol.Room
			if err = rows.Scan(&room.ID, &room.Name, &room.Creator, &room.Closed, &room.Last, new(int), new(int)); err != nil {
				return r, err
			}
			r.Rooms = append(r.Rooms, room)
		}
		if err = rows.Err(); err != nil {
			return r, err
		}
		for i := range r.Rooms {
			if r.Rooms[i].Members, err = members(tx, r.Rooms[i].ID); err != nil {
				return r, err
			}
		}
		return r, nil
	}
	var room protocol.Room
	var joined, seen int
	err = tx.QueryRow(query+" AND r.id=?", q.Chat, q.Target).Scan(&room.ID, &room.Name, &room.Creator, &room.Closed, &room.Last, &joined, &seen)
	if errors.Is(err, sql.ErrNoRows) {
		return r, errors.New("room membership required")
	}
	if err != nil {
		return r, err
	}
	if room.Members, err = members(tx, room.ID); err != nil {
		return r, err
	}
	switch q.Action {
	case "room-create":
		r.Room = &room
	case "room-history":
		r.History, err = roomHistory(tx, q, room, joined, seen)
	case "room-send":
		if room.Closed {
			return r, errors.New("room closed")
		}
		return postRoom(tx, who, q, room, joined, now)
	case "room-close", "room-leave":
		closeRoom := q.Action == "room-close"
		if closeRoom {
			if room.Creator != q.Chat {
				return r, errors.New("only the creator can close a room")
			}
			_, err = tx.Exec("UPDATE rooms SET closed=1 WHERE id=?", room.ID)
			room.Closed = true
		} else {
			if room.Creator == q.Chat && !room.Closed {
				return r, errors.New("close the room before leaving as creator")
			}
			_, err = tx.Exec("DELETE FROM room_members WHERE room_id=? AND chat_id=?", room.ID, q.Chat)
		}
		if err != nil {
			return r, err
		}
		_, err = tx.Exec(`UPDATE messages SET state='expired' WHERE state IN ('queued','leased') AND id IN
   (SELECT message_id FROM room_mail WHERE room_id=?) AND (? OR dest=? OR sender=?)`, room.ID, closeRoom, q.Chat, q.Chat)
		room.Members = nil
		r.Room = &room
	default:
		return r, errors.New("unknown room action")
	}
	return r, err
}

func members(tx *sql.Tx, id string) ([]protocol.Member, error) {
	rows, err := tx.Query(`SELECT m.chat_id,c.agent,c.node,coalesce(d.archived=0,0) FROM room_members m JOIN chats c ON c.id=m.chat_id
 LEFT JOIN directory d ON d.id=m.chat_id WHERE m.room_id=? ORDER BY m.chat_id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []protocol.Member
	for rows.Next() {
		var member protocol.Member
		if err = rows.Scan(&member.ID, &member.Agent, &member.Node, &member.Active); err != nil {
			return nil, err
		}
		result = append(result, member)
	}
	return result, rows.Err()
}

func roomHistory(tx *sql.Tx, q protocol.Request, room protocol.Room, joined, seen int) (*protocol.RoomHistory, error) {
	if q.Offset < 0 || q.Offset > room.Last {
		return nil, errors.New("invalid history cursor")
	}
	if q.Tail < 0 || q.Tail > 100 {
		return nil, errors.New("invalid tail count")
	}
	if q.Tail > 0 && q.Offset > 0 {
		return nil, errors.New("use --after or --last, not both")
	}
	start := max(q.Offset, joined)
	h := &protocol.RoomHistory{RoomID: room.ID, Members: room.Members, Posts: []protocol.Post{}, Next: start}
	query := `SELECT id,seq,sender,recipient,body,parent_id,created FROM room_posts
 WHERE room_id=? AND seq>? ORDER BY seq LIMIT 41`
	limitArg := 0
	if q.Tail > 0 {
		query = `SELECT id,seq,sender,recipient,body,parent_id,created FROM room_posts
 WHERE room_id=? AND seq>? ORDER BY seq DESC LIMIT ?`
		limitArg = q.Tail
	}
	var rows *sql.Rows
	var err error
	if q.Tail > 0 {
		rows, err = tx.Query(query, room.ID, start, limitArg)
	} else {
		rows, err = tx.Query(query, room.ID, start)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		if q.Tail == 0 && len(h.Posts) == 40 {
			h.More = true
			break
		}
		post := protocol.Post{RoomID: room.ID}
		if err = rows.Scan(&post.ID, &post.Seq, &post.From, &post.To, &post.Text, &post.Parent, &post.Created); err != nil {
			return nil, err
		}
		post.All = post.To == ""
		h.Posts = append(h.Posts, post)
		if q.Tail == 0 {
			h.Next = post.Seq
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	if q.Tail > 0 && len(h.Posts) > 0 {
		slices.Reverse(h.Posts)
		h.Next = h.Posts[len(h.Posts)-1].Seq
		start = h.Posts[0].Seq - 1
	}
	// A notification or a jump ahead must never mark earlier posts as read.
	if start <= seen && h.Next > seen {
		_, err = tx.Exec("UPDATE room_members SET seen=? WHERE room_id=? AND chat_id=?", h.Next, room.ID, q.Chat)
	}
	return h, err
}

func postRoom(tx *sql.Tx, who actor, q protocol.Request, room protocol.Room, joined int, now int64) (r protocol.Response, err error) {
	text := strings.TrimSpace(q.Text)
	if q.All == (q.To != "") || text == "" || utf8.RuneCountInString(text) > 4000 || strings.ContainsAny(text, "\x00\x1b") || len(q.Key) > 120 {
		return r, errors.New("select --to UUID or --all and a message of 1–4000 characters")
	}
	post := protocol.Post{RoomID: room.ID, From: q.Chat, To: q.To, All: q.All, Parent: q.Parent, Text: text, Created: now}
	// A client key survives a lost response. Without one, suppress exact repeats for 30 seconds.
	var same bool
	err = tx.QueryRow(`SELECT id,seq,created,(body=? AND recipient=? AND parent_id=?) FROM room_posts WHERE room_id=? AND sender=? AND
 ((request_key=? AND ?<>'') OR (?='' AND request_key IS NULL AND created>? AND body=? AND recipient=? AND parent_id=?))
 ORDER BY seq DESC LIMIT 1`, text, q.To, q.Parent, room.ID, q.Chat, q.Key, q.Key, q.Key, now-30, text, q.To, q.Parent).Scan(&post.ID, &post.Seq, &post.Created, &same)
	if err == nil {
		if !same {
			return r, errors.New("key already used for a different post")
		}
		return roomReceipt(tx, post)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return r, err
	}
	hops := 1
	if q.Parent != "" {
		if tx.QueryRow("SELECT hops+1 FROM room_posts WHERE room_id=? AND id=? AND seq>?", room.ID, q.Parent, joined).Scan(&hops) != nil || hops > 12 {
			return r, errors.New("unknown parent in this room or reply depth exceeded")
		}
	}
	var dests []string
	for _, m := range room.Members {
		if m.ID != q.Chat && m.Active && (q.All || m.ID == q.To) {
			dests = append(dests, m.ID)
		}
	}
	if len(dests) == 0 {
		return r, errors.New("select another active member")
	}
	if r.RetryAfter, err = roomLimit(tx, room.ID, dests, now); err != nil || r.RetryAfter > 0 {
		return r, err
	}
	post.ID = "post-" + rand.Text()[:16]
	post.Seq = room.Last + 1
	if _, err = tx.Exec("UPDATE rooms SET last_seq=? WHERE id=?", post.Seq, room.ID); err != nil {
		return r, err
	}
	if _, err = tx.Exec(`INSERT INTO room_posts(id,room_id,seq,sender,recipient,body,parent_id,hops,created,request_key)
 VALUES(?,?,?,?,?,?,?,?,?,nullif(?,''))`, post.ID, room.ID, post.Seq, q.Chat, q.To, text, q.Parent, hops, now, q.Key); err != nil {
		return r, err
	}
	label := protocol.MessageLabelForNode(who.agent, who.node, fmt.Sprintf("Комната «%s» · %s #%d · %s", room.Name, room.ID[5:11], post.Seq, q.Chat[:8]))
	for _, dest := range dests {
		mid := "msg-" + rand.Text()[:16]
		if _, err = tx.Exec("INSERT INTO messages(id,sender,dest,body,parent,hops,created,ready) VALUES(?,?,?,'','',?,?,?)", mid, q.Chat, dest, hops, now, now); err != nil {
			return r, err
		}
		if _, err = tx.Exec("INSERT INTO room_deliveries VALUES(?,?,?)", mid, post.ID, dest); err != nil {
			return r, err
		}
		if _, err = tx.Exec("INSERT INTO delivery_labels VALUES(?,?)", mid, label); err != nil {
			return r, err
		}
	}
	return roomReceipt(tx, post)
}

func roomReceipt(tx *sql.Tx, post protocol.Post) (r protocol.Response, err error) {
	rows, err := tx.Query("SELECT dest,message_id FROM room_deliveries WHERE post_id=?", post.ID)
	if err != nil {
		return r, err
	}
	defer rows.Close()
	post.Deliveries = map[string]string{}
	for rows.Next() {
		var dest, id string
		if err = rows.Scan(&dest, &id); err != nil {
			return r, err
		}
		post.Deliveries[dest] = id
	}
	r.Post = &post
	return r, rows.Err()
}

// Count each post once, and each intended wake once across all rooms.
// A rejected broadcast creates neither a sequence gap nor a partial fan-out.
func roomLimit(tx *sql.Tx, id string, dests []string, now int64) (int64, error) {
	var until int64
	err := tx.QueryRow(`SELECT max(coalesce((SELECT created+60 FROM room_posts WHERE room_id=? ORDER BY created DESC LIMIT 1 OFFSET 3),0),
 coalesce((SELECT created+600 FROM room_posts WHERE room_id=? ORDER BY created DESC LIMIT 1 OFFSET 11),0))`, id, id).Scan(&until)
	if err != nil {
		return 0, err
	}
	for _, dest := range dests {
		var next int64
		err = tx.QueryRow(`SELECT coalesce((SELECT m.created+60 FROM messages m JOIN room_deliveries d ON d.message_id=m.id
  WHERE d.dest=? AND m.created>? ORDER BY m.created DESC LIMIT 1 OFFSET 5),0)`, dest, now-60).Scan(&next)
		if err != nil {
			return 0, err
		}
		until = max(until, next)
	}
	return max(0, until-now), nil
}
