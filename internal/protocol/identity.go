package protocol

import (
	"fmt"
	"log"
	"os"
	"os/user"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

const (
	Codex       = "codex"
	Antigravity = "antigravity"
	DeepSeek    = "deepseek"
	DefaultNode = "local"
)

var NodeID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)

type RemoteNode struct {
	ID    string
	User  string
	Label string
}

type PeerIdentity struct {
	Agent  string
	Node   string
	Remote bool
}

func SocketPath() string { return Setting("MANDARIN_SOCKET", "/run/mandarin/bridge.sock") }

func ValidAgent(agent string) bool {
	return agent == Codex || agent == Antigravity || agent == DeepSeek
}

func LocalNode() string {
	return Setting("MANDARIN_NODE", DefaultNode)
}

func validNodeLabel(label string) bool {
	return label != "" && label == CleanTitle(label) && !strings.Contains(label, " · ") && utf8.RuneCountInString(label) <= 32
}

func validUnixUser(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	return !strings.ContainsFunc(name, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r) || r == '/' || r == ',' || r == ':'
	})
}

func ParseRemoteNodes(raw, localNode, localLabel string) ([]RemoteNode, error) {
	if raw == "" {
		return nil, nil
	}
	ids := map[string]bool{localNode: true}
	users := map[string]bool{}
	labels := map[string]bool{}
	if localLabel != "" {
		labels[strings.ToLower(localLabel)] = true
	}
	var nodes []RemoteNode
	for _, entry := range strings.Split(raw, ",") {
		parts := strings.SplitN(entry, ":", 3)
		if len(parts) < 2 {
			return nil, fmt.Errorf("invalid remote node entry %q", entry)
		}
		id, username := parts[0], parts[1]
		label := id
		if len(parts) == 3 {
			label = parts[2]
		}
		if !NodeID.MatchString(id) || ids[id] {
			return nil, fmt.Errorf("invalid or duplicate remote node id %q", id)
		}
		if !validUnixUser(username) || users[username] {
			return nil, fmt.Errorf("invalid or duplicate remote node user %q", username)
		}
		if !validNodeLabel(label) || labels[strings.ToLower(label)] {
			return nil, fmt.Errorf("invalid or duplicate remote node label %q", label)
		}
		ids[id] = true
		users[username] = true
		labels[strings.ToLower(label)] = true
		nodes = append(nodes, RemoteNode{ID: id, User: username, Label: label})
	}
	return nodes, nil
}

func RemoteNodes() []RemoteNode {
	nodes, err := ParseRemoteNodes(os.Getenv("MANDARIN_REMOTE_NODES"), LocalNode(), os.Getenv("MANDARIN_NODE_LABEL"))
	if err != nil {
		return nil
	}
	return nodes
}

func NodeLabel(node string) string {
	if node == "" || node == LocalNode() {
		return os.Getenv("MANDARIN_NODE_LABEL")
	}
	for _, rn := range RemoteNodes() {
		if rn.ID == node {
			return rn.Label
		}
	}
	return node
}

func uid(name string) uint32 {
	u, err := user.Lookup(name)
	if err != nil {
		log.Fatal(err)
	}
	n, err := strconv.ParseUint(u.Uid, 10, 32)
	if err != nil {
		log.Fatal(err)
	}
	return uint32(n)
}

var PeerIdentities = sync.OnceValue(func() map[uint32]PeerIdentity {
	localNode := LocalNode()
	peers := make(map[uint32]PeerIdentity)
	for _, agent := range []string{Codex, Antigravity, DeepSeek} {
		id := uid(os.Getenv("MANDARIN_" + strings.ToUpper(agent) + "_USER"))
		if id == 0 || peers[id].Node != "" {
			log.Fatal("Mandarin requires distinct non-root accounts")
		}
		peers[id] = PeerIdentity{Agent: agent, Node: localNode}
	}
	remoteNodes, err := ParseRemoteNodes(os.Getenv("MANDARIN_REMOTE_NODES"), localNode, os.Getenv("MANDARIN_NODE_LABEL"))
	if err != nil {
		log.Fatal(err)
	}
	for _, rn := range remoteNodes {
		id := uid(rn.User)
		if id == 0 || peers[id].Node != "" {
			log.Fatal("Mandarin requires distinct non-root accounts")
		}
		peers[id] = PeerIdentity{Node: rn.ID, Remote: true}
	}
	return peers
})

func LocalPeer() PeerIdentity {
	return PeerIdentities()[uint32(os.Getuid())]
}

func LocalAgent() string {
	return LocalPeer().Agent
}
