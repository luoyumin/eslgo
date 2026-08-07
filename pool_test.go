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
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luoyumin/eslgo/command"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fsHandler is a fake-FreeSWITCH connection handler: it authenticates, then
// replies to `api` after apiDelay and, on an event subscription, pushes one
// test event.
func fsHandler(apiDelay time.Duration) func(idx int, c net.Conn, r *bufio.Reader) {
	return func(idx int, c net.Conn, r *bufio.Reader) {
		if !fsAuthOK(c, r) {
			return
		}
		for {
			cmd := fsReadCommand(r)
			if cmd == "" {
				return
			}
			switch {
			case strings.HasPrefix(cmd, "event"), strings.HasPrefix(cmd, "myevents"):
				_, _ = c.Write([]byte("Content-Type: command/reply\r\nReply-Text: +OK\r\n\r\n"))
				body := "Event-Name: HEARTBEAT\r\n\r\n"
				_, _ = c.Write([]byte(fmt.Sprintf("Content-Length: %d\r\nContent-Type: text/event-plain\r\n\r\n%s", len(body), body)))
			case strings.HasPrefix(cmd, "api"):
				if apiDelay > 0 {
					time.Sleep(apiDelay)
				}
				_, _ = c.Write([]byte("Content-Type: api/response\r\nContent-Length: 3\r\n\r\n+OK"))
			default:
				_, _ = c.Write([]byte("Content-Type: command/reply\r\nReply-Text: +OK\r\n\r\n"))
			}
		}
	}
}

// Commands dispatched to the pool must run concurrently across connections
// rather than serialize on a single one.
func TestPoolParallelDispatch(t *testing.T) {
	const delay = 200 * time.Millisecond
	addr, stop, _ := startFakeFS(t, fsHandler(delay))
	defer stop()

	opts := PoolOptions{CommandConns: 3}
	opts.Password = "x"
	pool, err := NewPool(addr, opts)
	require.NoError(t, err)
	defer pool.Close()

	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err := pool.SendCommand(ctx, command.API{Command: "status"})
			assert.NoError(t, err)
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	// Serial on one connection would take ~3*delay; a pool of 3 should be ~delay.
	assert.Less(t, elapsed, 3*delay/2, "commands appear to be serialized (elapsed %s)", elapsed)
	t.Logf("3 x %s commands finished in %s across a pool of 3", delay, elapsed)
}

// The dedicated event connection delivers events once; command connections do
// not subscribe (so no duplicate delivery).
func TestPoolEventConn(t *testing.T) {
	addr, stop, _ := startFakeFS(t, fsHandler(0))
	defer stop()

	opts := PoolOptions{CommandConns: 2, WithEventConn: true}
	opts.Password = "x"
	pool, err := NewPool(addr, opts)
	require.NoError(t, err)
	defer pool.Close()

	events := make(chan string, 8)
	_, err = pool.OnEvent(func(e *Event) { events <- e.GetName() })
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, pool.EnableEvents(ctx))

	select {
	case name := <-events:
		assert.Equal(t, "HEARTBEAT", name)
	case <-time.After(3 * time.Second):
		t.Fatal("no event received from the dedicated event connection")
	}

	// Exactly one event connection subscribed, so we must not get a duplicate.
	select {
	case name := <-events:
		t.Fatalf("received a duplicate event: %s", name)
	case <-time.After(300 * time.Millisecond):
	}
}

// Dedicated returns a usable standalone connection.
func TestPoolDedicated(t *testing.T) {
	addr, stop, _ := startFakeFS(t, fsHandler(0))
	defer stop()

	opts := PoolOptions{CommandConns: 1}
	opts.Password = "x"
	pool, err := NewPool(addr, opts)
	require.NoError(t, err)
	defer pool.Close()

	conn, err := pool.Dedicated()
	require.NoError(t, err)
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	res, err := conn.SendCommand(ctx, command.API{Command: "status"})
	require.NoError(t, err)
	assert.True(t, res.IsOk())
}

// OriginateCall runs on a pooled command connection.
func TestPoolOriginate(t *testing.T) {
	addr, stop, _ := startFakeFS(t, fsHandler(0))
	defer stop()

	opts := PoolOptions{CommandConns: 2}
	opts.Password = "x"
	pool, err := NewPool(addr, opts)
	require.NoError(t, err)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = pool.OriginateCall(ctx, true, Leg{CallURL: "user/100"}, Leg{CallURL: "&park()"}, nil)
	require.NoError(t, err)
}

// EnterpriseOriginateCall runs on a pooled command connection.
func TestPoolEnterpriseOriginate(t *testing.T) {
	addr, stop, _ := startFakeFS(t, fsHandler(0))
	defer stop()

	opts := PoolOptions{CommandConns: 1}
	opts.Password = "x"
	pool, err := NewPool(addr, opts)
	require.NoError(t, err)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = pool.EnterpriseOriginateCall(ctx, true, nil, Leg{CallURL: "&park()"}, Leg{CallURL: "user/100"})
	require.NoError(t, err)
}

// A pool created without WithEventConn reports errors for the event APIs.
func TestPoolNoEventConn(t *testing.T) {
	addr, stop, _ := startFakeFS(t, fsHandler(0))
	defer stop()

	opts := PoolOptions{CommandConns: 1}
	opts.Password = "x"
	pool, err := NewPool(addr, opts)
	require.NoError(t, err)
	defer pool.Close()

	assert.Nil(t, pool.EventConn())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	assert.Error(t, pool.EnableEvents(ctx))
	_, err = pool.OnEvent(func(*Event) {})
	assert.Error(t, err)
}

// NewPool must fail (and clean up) if a server is unreachable.
func TestPoolDialFailure(t *testing.T) {
	opts := PoolOptions{CommandConns: 2}
	opts.Password = "x"
	_, err := NewPool("127.0.0.1:1", opts) // nothing listening
	assert.Error(t, err)
}
