package protocol

import "regexp"

type ChatInfo struct {
	Title     string
	UpdatedAt int64
	Subagent  bool
	Archived  *bool `json:",omitempty"`
}

type Request struct {
	Agent    string   `json:",omitempty"`
	WaitSec  int      `json:",omitempty"`
	Model    string   `json:",omitempty"`
	Effort   string   `json:",omitempty"`
	Members  []string `json:",omitempty"`
	Paths    []string `json:",omitempty"`
	TTL      int      `json:",omitempty"`
	To       string   `json:",omitempty"`
	All      bool     `json:",omitempty"`
	Parent   string   `json:",omitempty"`
	Titles   map[string]*ChatInfo
	Archived bool
	Key      string
	Title    string
	Offset   int
	Tail     int `json:",omitempty"`
	View     *View
	Action   string
	Chat     string
	Project  string
	Target   string
	Text     string
}

type Chat struct {
	ID     string `json:"id"`
	Agent  string `json:"agent"`
	Node   string `json:"node,omitempty"`
	Name   string `json:"name"`
	Title  string `json:"title,omitempty"`
	Shared bool   `json:"readable,omitempty"`
}

type Message struct {
	Node      string `json:"node,omitempty"`
	Model     string `json:"model,omitempty"`
	RoomID    string `json:"room_id,omitempty"`
	PostID    string `json:"post_id,omitempty"`
	Seq       int    `json:"seq,omitempty"`
	After     *int   `json:"after_seq,omitempty"`
	Parent    string `json:"parent_post_id,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Ambiguous bool   `json:"ambiguous,omitempty"`
	Label     string `json:"label,omitempty"`
	ID        string `json:"id,omitempty"`
	From      string `json:"from,omitempty"`
	To        string `json:"to,omitempty"`
	Text      string `json:"text,omitempty"`
	Reply     string `json:"reply_to,omitempty"`
	Status    string `json:"status,omitempty"`
}

type FileLock struct {
	Path    string `json:"path"`
	Owner   string `json:"owner"`
	Agent   string `json:"agent"`
	Node    string `json:"node,omitempty"`
	Name    string `json:"name,omitempty"`
	Title   string `json:"title,omitempty"`
	Note    string `json:"note,omitempty"`
	Created int64  `json:"created"`
	Expires int64  `json:"expires"`
}

type Response struct {
	Locks      []FileLock   `json:",omitempty"`
	Conflicts  []FileLock   `json:",omitempty"`
	Rooms      []Room       `json:",omitempty"`
	Room       *Room        `json:",omitempty"`
	Post       *Post        `json:",omitempty"`
	History    *RoomHistory `json:",omitempty"`
	RetryAfter int64        `json:",omitempty"`
	Hint       string       `json:",omitempty"`
	Watch      string
	Refresh    []string
	Task       *Request
	View       *View
	Error      string
	Message    Message
	Chats      []Chat
	Inbox      []Message
}

type Entry struct {
	Role string `json:"role"`
	Text string `json:"text"`
}

type View struct {
	Model   string  `json:"model,omitempty"`
	Effort  string  `json:"effort,omitempty"`
	ID      string  `json:"id"`
	Title   string  `json:"title,omitempty"`
	State   string  `json:"state,omitempty"`
	Entries []Entry `json:"entries,omitempty"`
	Next    int     `json:"next,omitempty"`
	Error   string  `json:"error,omitempty"`
}

var UUID = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)
