package protocol

import (
	"errors"
	"regexp"
)

type ChatInfo struct {
	Title     string
	UpdatedAt int64
	Subagent  bool
}

const TaskEdit = "task-edit"

type Request struct {
	Split       int        `json:",omitempty"`
	Parts       []TaskPart `json:",omitempty"`
	ReportStart *int       `json:",omitempty"`
	GrantNotice bool       `json:"-"`
	Model       string     `json:",omitempty"`
	Members     []string   `json:",omitempty"`
	To          string     `json:",omitempty"`
	All         bool       `json:",omitempty"`
	Parent      string     `json:",omitempty"`
	Fingerprint string     `json:",omitempty"`
	Paths       []string   `json:",omitempty"`
	Rights      string
	Scope       string
	Approval    string
	Titles      map[string]*ChatInfo
	Archived    bool
	Key         string
	Title       string
	Offset      int
	View        *View
	Action      string
	Chat        string
	Project     string
	Target      string
	Text        string
}

type Chat struct {
	ID     string `json:"id"`
	Agent  string `json:"agent"`
	Name   string `json:"name"`
	Title  string `json:"title,omitempty"`
	Shared bool   `json:"readable,omitempty"`
}

type Message struct {
	GrantIDs   []string `json:"grant_ids,omitempty"`
	Model      string   `json:"model,omitempty"`
	RoomID     string   `json:"room_id,omitempty"`
	PostID     string   `json:"post_id,omitempty"`
	Seq        int      `json:"seq,omitempty"`
	After      *int     `json:"after_seq,omitempty"`
	Parent     string   `json:"parent_post_id,omitempty"`
	StartTitle string   `json:"start_title,omitempty"`
	Kind       string   `json:"kind,omitempty"`
	Ambiguous  bool     `json:"ambiguous,omitempty"`
	Label      string   `json:"label,omitempty"`
	ID         string   `json:"id,omitempty"`
	From       string   `json:"from,omitempty"`
	To         string   `json:"to,omitempty"`
	Text       string   `json:"text,omitempty"`
	Reply      string   `json:"reply_to,omitempty"`
	Status     string   `json:"status,omitempty"`
}

type Response struct {
	Batch         *Batch       `json:",omitempty"`
	Rooms         []Room       `json:",omitempty"`
	Room          *Room        `json:",omitempty"`
	Post          *Post        `json:",omitempty"`
	History       *RoomHistory `json:",omitempty"`
	RetryAfter    int64        `json:",omitempty"`
	Watch         string
	WatchGrant    string
	WatchBoundary string `json:",omitempty"`
	Offset        int
	Grants        []Grant
	Grant         *Grant
	Refresh       []string
	Task          *Request
	View          *View
	Error         string
	Message       Message
	Chats         []Chat
	Inbox         []Message
}

type Entry struct {
	Role string `json:"role"`
	Text string `json:"text"`
}

type View struct {
	ReportStart int     `json:"-"`
	Model       string  `json:"model,omitempty"`
	GrantID     string  `json:"grant_id,omitempty"`
	Question    string  `json:"question,omitempty"`
	Boundary    string  `json:"-"`
	Instruction string  `json:"instruction,omitempty"`
	At          int64   `json:"at,omitempty"`
	ID          string  `json:"id"`
	Title       string  `json:"title,omitempty"`
	State       string  `json:"state,omitempty"`
	Entries     []Entry `json:"entries,omitempty"`
	Next        int     `json:"next,omitempty"`
	Error       string  `json:"error,omitempty"`
}

// A grant is a receipt for one task, never a command to execute. Its authority
// comes from the user's matching request, not the notification or its sender.
type Grant struct {
	BatchID  string `json:"batch_id,omitempty"`
	ParentID string `json:"parent_id,omitempty"`
	Allowed  bool   `json:"allowed,omitempty"`
	Accepted bool   `json:"accepted,omitempty"`
	ID       string `json:"id"`
	From     string `json:"from"`
	To       string `json:"to"`
	Rights   string `json:"rights"`
	Scope    string `json:"scope"`
	Task     string `json:"task"`
	Approval string `json:"approval,omitempty"`
	Expires  int64  `json:"expires"`
	State    string `json:"state"`
}

var UUID = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)

var ErrNoApproval = errors.New("a recent matching direct user request is required")
