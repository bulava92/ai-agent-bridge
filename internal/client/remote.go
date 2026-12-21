package client

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"net"
	"time"

	"mandarin/internal/protocol"
)

const (
	maxRemoteLine = 2 << 20
	maxWaitSec    = 25
	pollInterval  = 500 * time.Millisecond
)

// Exchange sends one raw request to the broker Unix socket without running hub-local adapters.
func Exchange(q protocol.Request) (protocol.Response, error) {
	var r protocol.Response
	c, err := net.DialTimeout("unix", protocol.SocketPath(), 2*time.Second)
	if err != nil {
		return r, err
	}
	defer c.Close()
	timeout := 45 * time.Second
	if q.Action == "create" {
		timeout = 80 * time.Second
	}
	c.SetDeadline(time.Now().Add(timeout))
	if err = json.NewEncoder(c).Encode(q); err != nil {
		return r, err
	}
	if err = json.NewDecoder(c).Decode(&r); err != nil {
		return r, err
	}
	return r, nil
}

func hasTakeWork(r protocol.Response) bool {
	return r.Error != "" || r.Message.ID != "" || r.Task != nil || r.Watch != "" || len(r.Refresh) > 0
}

// StreamRemote proxies newline-delimited JSON requests from a remote SSH session
// to the broker while keeping take long-polling local to the hub.
func StreamRemote(in io.Reader, out io.Writer, call func(protocol.Request) (protocol.Response, error), sleep func(time.Duration)) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 64*1024), maxRemoteLine)
	enc := json.NewEncoder(out)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var q protocol.Request
		var r protocol.Response
		if err := json.Unmarshal(line, &q); err != nil {
			r = protocol.Response{Error: "invalid request JSON"}
		} else {
			r = dispatchRemote(q, call, sleep)
		}
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			_ = enc.Encode(protocol.Response{Error: "request too large"})
		}
		return err
	}
	return nil
}

func dispatchRemote(q protocol.Request, call func(protocol.Request) (protocol.Response, error), sleep func(time.Duration)) protocol.Response {
	waitSec := q.WaitSec
	q.WaitSec = 0
	if waitSec > maxWaitSec {
		waitSec = maxWaitSec
	}
	r, err := call(q)
	if err != nil {
		return protocol.Response{Error: err.Error()}
	}
	if q.Action != "take" || waitSec <= 0 || hasTakeWork(r) {
		return r
	}
	deadline := time.Now().Add(time.Duration(waitSec) * time.Second)
	for time.Now().Before(deadline) {
		step := pollInterval
		if rem := time.Until(deadline); rem < step {
			step = rem
		}
		sleep(step)
		r, err = call(q)
		if err != nil {
			return protocol.Response{Error: err.Error()}
		}
		if hasTakeWork(r) {
			return r
		}
	}
	return r
}
