/*
 * Copyright (c) 2020 Percipia
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Contributor(s):
 * luoyumin <https://github.com/luoyumin>
 */
package eslgo

import (
	"bufio"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeFS is a minimal in-process ESL server used to drive reconnect/heartbeat
// branches deterministically without a real FreeSWITCH. handle is invoked in its
// own goroutine for every accepted connection, with a 1-based connection index.
func startFakeFS(t *testing.T, handle func(idx int, c net.Conn, r *bufio.Reader)) (addr string, stop func(), connCount func() int) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var mu sync.Mutex
	n := 0
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			n++
			idx := n
			mu.Unlock()
			go handle(idx, c, bufio.NewReader(c))
		}
	}()
	return ln.Addr().String(), func() { _ = ln.Close() }, func() int {
		mu.Lock()
		defer mu.Unlock()
		return n
	}
}

// fsReadCommand reads a single ESL command line from the client and consumes the
// blank line that terminates it.
func fsReadCommand(r *bufio.Reader) string {
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return ""
		}
		if s := strings.TrimRight(line, "\r\n"); s != "" {
			_, _ = r.ReadString('\n') // consume the trailing blank line
			return s
		}
	}
}

// fsAuthOK performs the server side of the auth handshake, accepting any password.
func fsAuthOK(c net.Conn, r *bufio.Reader) bool {
	if _, err := c.Write([]byte("Content-Type: auth/request\r\n\r\n")); err != nil {
		return false
	}
	_ = fsReadCommand(r) // the "auth <pass>" command
	_, err := c.Write([]byte("Content-Type: command/reply\r\nReply-Text: +OK accepted\r\n\r\n"))
	return err == nil
}

// OnDisconnect must fire when the caller closes the connection themselves
// (the documented "closed by us" case).
func TestOnDisconnectFiresOnUserClose(t *testing.T) {
	disconnected := make(chan struct{}, 1)
	addr, stop, _ := startFakeFS(t, func(idx int, c net.Conn, r *bufio.Reader) {
		if !fsAuthOK(c, r) {
			return
		}
		for fsReadCommand(r) != "" {
		}
	})
	defer stop()

	opts := DefaultInboundOptions
	opts.Password = "x"
	opts.OnDisconnect = func() {
		select {
		case disconnected <- struct{}{}:
		default:
		}
	}

	conn, err := opts.Dial(addr)
	require.NoError(t, err)

	conn.Close()

	select {
	case <-disconnected:
	case <-time.After(2 * time.Second):
		t.Fatal("OnDisconnect was not called on user Close()")
	}
}

// #1: a heartbeat that never gets a reply must drop the connection and trigger a
// reconnect (on the same *Conn).
func TestHeartbeatFailureTriggersReconnect(t *testing.T) {
	reconnected := make(chan struct{}, 4)

	addr, stop, connCount := startFakeFS(t, func(idx int, c net.Conn, r *bufio.Reader) {
		if !fsAuthOK(c, r) {
			return
		}
		if idx == 1 {
			// Swallow everything — never reply to the heartbeat `api status`.
			for fsReadCommand(r) != "" {
			}
			return
		}
		// Reconnected session: reply to api/heartbeat so it stays healthy.
		for {
			cmd := fsReadCommand(r)
			if cmd == "" {
				return
			}
			if strings.HasPrefix(cmd, "api") {
				_, _ = c.Write([]byte("Content-Type: api/response\r\nContent-Length: 3\r\n\r\n+OK"))
			}
		}
	})
	defer stop()

	opts := DefaultInboundOptions
	opts.Password = "x"
	opts.Heartbeat = 200 * time.Millisecond
	opts.HeartbeatTimeout = 200 * time.Millisecond
	opts.AutoReconnect = true
	opts.ReconnectMinBackoff = 50 * time.Millisecond
	opts.OnReconnect = func() {
		select {
		case reconnected <- struct{}{}:
		default:
		}
	}

	conn, err := opts.Dial(addr)
	require.NoError(t, err)
	defer conn.Close()

	select {
	case <-reconnected:
	case <-time.After(5 * time.Second):
		t.Fatal("heartbeat failure did not trigger a reconnect")
	}
	assert.GreaterOrEqual(t, connCount(), 2, "expected at least one reconnect dial")
}

// #2: when every reconnect fails, give up after ReconnectMaxAttempts and close
// the connection permanently (firing OnDisconnect on the drop).
func TestReconnectGivesUpAfterMaxAttempts(t *testing.T) {
	disconnected := make(chan struct{}, 8)

	addr, stop, connCount := startFakeFS(t, func(idx int, c net.Conn, r *bufio.Reader) {
		if idx == 1 {
			// Authenticate, then drop the client to start the reconnect cycle.
			fsAuthOK(c, r)
			_ = c.Close()
			return
		}
		// Every reconnect attempt: reject auth so authentication fails.
		_, _ = c.Write([]byte("Content-Type: auth/request\r\n\r\n"))
		_ = fsReadCommand(r)
		_, _ = c.Write([]byte("Content-Type: command/reply\r\nReply-Text: -ERR invalid\r\n\r\n"))
	})
	defer stop()

	opts := DefaultInboundOptions
	opts.Password = "x"
	opts.AutoReconnect = true
	opts.ReconnectMinBackoff = 20 * time.Millisecond
	opts.ReconnectMaxBackoff = 20 * time.Millisecond
	opts.ReconnectMaxAttempts = 2
	opts.OnDisconnect = func() {
		select {
		case disconnected <- struct{}{}:
		default:
		}
	}

	conn, err := opts.Dial(addr)
	require.NoError(t, err)
	defer conn.Close()

	// After the drop, two auth-rejecting reconnect attempts should exhaust the
	// cap and permanently close the connection (baseCtx cancelled).
	select {
	case <-conn.baseCtx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("connection did not give up and close after max attempts")
	}

	// OnDisconnect fires (asynchronously) on the permanent close.
	select {
	case <-disconnected:
	case <-time.After(2 * time.Second):
		t.Fatal("OnDisconnect was not called")
	}
	// 1 initial + 2 failed reconnect attempts.
	assert.GreaterOrEqual(t, connCount(), 3)
}
