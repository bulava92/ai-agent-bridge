package protocol

import (
	"log"
	"os"
	"os/user"
	"strconv"
	"strings"
	"sync"
)

const (
	Codex       = "codex"
	Antigravity = "antigravity"
	DeepSeek    = "deepseek"
)

func SocketPath() string { return Setting("MANDARIN_SOCKET", "/run/mandarin/bridge.sock") }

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

var Platforms = sync.OnceValue(func() map[uint32]string {
	agents := make(map[uint32]string)
	for _, agent := range []string{Codex, Antigravity, DeepSeek} {
		id := uid(os.Getenv("MANDARIN_" + strings.ToUpper(agent) + "_USER"))
		if id == 0 || agents[id] != "" {
			log.Fatal("Mandarin requires three distinct non-root accounts")
		}
		agents[id] = agent
	}
	return agents
})

func LocalAgent() string {
	return Platforms()[uint32(os.Getuid())]
}
