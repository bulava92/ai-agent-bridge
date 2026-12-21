package protocol

type Room struct {
	ID      string   `json:"room_id"`
	Name    string   `json:"name"`
	Creator string   `json:"creator"`
	Closed  bool     `json:"closed"`
	Last    int      `json:"last_seq"`
	Members []Member `json:"members,omitempty"`
}

type Member struct {
	ID     string `json:"chat_id"`
	Agent  string `json:"agent"`
	Node   string `json:"node,omitempty"`
	Active bool   `json:"active"`
}

type Post struct {
	ID         string            `json:"post_id"`
	RoomID     string            `json:"room_id"`
	Seq        int               `json:"seq"`
	From       string            `json:"from"`
	To         string            `json:"to,omitempty"`
	All        bool              `json:"all,omitempty"`
	Parent     string            `json:"parent_post_id,omitempty"`
	Text       string            `json:"text"`
	Created    int64             `json:"created"`
	Deliveries map[string]string `json:"deliveries,omitempty"`
}

type RoomHistory struct {
	RoomID  string   `json:"room_id"`
	Members []Member `json:"members"`
	Posts   []Post   `json:"posts"`
	Next    int      `json:"next"`
	More    bool     `json:"more"`
}
