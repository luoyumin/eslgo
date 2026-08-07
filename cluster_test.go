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
	"context"
	"sync"
	"testing"
	"time"

	"github.com/luoyumin/eslgo/command"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A cluster over two servers must aggregate both servers' events (host-tagged)
// and broadcast a command to both.
func TestClusterAggregateAndBroadcast(t *testing.T) {
	addrA, stopA, _ := startFakeFS(t, fsHandler(0))
	defer stopA()
	addrB, stopB, _ := startFakeFS(t, fsHandler(0))
	defer stopB()

	var mu sync.Mutex
	eventsByHost := map[string]int{}
	gotBoth := make(chan struct{}, 1)

	cl := NewCluster()
	defer cl.Close()
	cl.OnEvent(func(host string, e *Event) {
		mu.Lock()
		eventsByHost[host]++
		n := len(eventsByHost)
		mu.Unlock()
		if n == 2 {
			select {
			case gotBoth <- struct{}{}:
			default:
			}
		}
	})

	opts := PoolOptions{CommandConns: 1, WithEventConn: true}
	opts.Password = "x"
	require.NoError(t, cl.Add(addrA, opts))
	require.NoError(t, cl.Add(addrB, opts))
	assert.ElementsMatch(t, []string{addrA, addrB}, cl.Hosts())

	// Adding the same server twice is rejected.
	assert.Error(t, cl.Add(addrA, opts))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, cl.EnableEvents(ctx)) // triggers a test event on each server

	select {
	case <-gotBoth:
	case <-time.After(5 * time.Second):
		t.Fatal("did not receive an event from both servers")
	}
	mu.Lock()
	assert.Equal(t, 1, eventsByHost[addrA])
	assert.Equal(t, 1, eventsByHost[addrB])
	mu.Unlock()

	// Broadcast reaches both servers.
	results := cl.Broadcast(ctx, command.API{Command: "status"})
	assert.Len(t, results, 2)
	for host, res := range results {
		assert.NoError(t, res.Err, "broadcast to %s", host)
		assert.True(t, res.Response.IsOk(), "broadcast to %s", host)
	}

	// Targeted routing via On(host).
	require.NotNil(t, cl.On(addrA))
	res, err := cl.On(addrA).SendCommand(ctx, command.API{Command: "status"})
	require.NoError(t, err)
	assert.True(t, res.IsOk())
	assert.Nil(t, cl.On("nope:9999"))

	// Remove drops the server.
	cl.Remove(addrB)
	assert.ElementsMatch(t, []string{addrA}, cl.Hosts())
}

// OriginateCall load-balances new calls across servers (default round-robin) and
// returns the chosen host.
func TestClusterOriginateRoundRobin(t *testing.T) {
	addrA, stopA, _ := startFakeFS(t, fsHandler(0))
	defer stopA()
	addrB, stopB, _ := startFakeFS(t, fsHandler(0))
	defer stopB()

	cl := NewCluster()
	defer cl.Close()
	opts := PoolOptions{CommandConns: 1}
	opts.Password = "x"
	require.NoError(t, cl.Add(addrA, opts))
	require.NoError(t, cl.Add(addrB, opts))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		host, _, err := cl.OriginateCall(ctx, true, Leg{CallURL: "user/100"}, Leg{CallURL: "&park()"}, nil)
		require.NoError(t, err)
		seen[host] = true
	}
	assert.Len(t, seen, 2, "round-robin should use both servers across 2 calls")
}

// EnterpriseOriginateCall load-balances and returns the chosen host.
func TestClusterEnterpriseOriginate(t *testing.T) {
	addr, stop, _ := startFakeFS(t, fsHandler(0))
	defer stop()

	cl := NewCluster()
	defer cl.Close()
	opts := PoolOptions{CommandConns: 1}
	opts.Password = "x"
	require.NoError(t, cl.Add(addr, opts))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	host, _, err := cl.EnterpriseOriginateCall(ctx, true, nil, Leg{CallURL: "&park()"}, Leg{CallURL: "user/100"})
	require.NoError(t, err)
	assert.Equal(t, addr, host)
}

// Originating on an empty cluster, or with a balancer that selects nothing, errors.
func TestClusterOriginateErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	empty := NewCluster()
	defer empty.Close()
	_, _, err := empty.OriginateCall(ctx, true, Leg{}, Leg{}, nil)
	assert.Error(t, err)
	assert.Nil(t, empty.On("nope"))
	assert.Empty(t, empty.Hosts())

	addr, stop, _ := startFakeFS(t, fsHandler(0))
	defer stop()
	cl := NewCluster()
	defer cl.Close()
	opts := PoolOptions{CommandConns: 1}
	opts.Password = "x"
	require.NoError(t, cl.Add(addr, opts))
	cl.SetBalancer(func([]string) string { return "" }) // selects no server
	_, _, err = cl.OriginateCall(ctx, true, Leg{CallURL: "&park()"}, Leg{CallURL: "user/100"}, nil)
	assert.Error(t, err)
}

// A custom balancer decides which server new calls land on.
func TestClusterCustomBalancer(t *testing.T) {
	addrA, stopA, _ := startFakeFS(t, fsHandler(0))
	defer stopA()
	addrB, stopB, _ := startFakeFS(t, fsHandler(0))
	defer stopB()

	cl := NewCluster()
	defer cl.Close()
	opts := PoolOptions{CommandConns: 1}
	opts.Password = "x"
	require.NoError(t, cl.Add(addrA, opts))
	require.NoError(t, cl.Add(addrB, opts))
	cl.SetBalancer(func(hosts []string) string { return addrA }) // pin to A

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		host, _, err := cl.OriginateCall(ctx, true, Leg{CallURL: "user/100"}, Leg{CallURL: "&park()"}, nil)
		require.NoError(t, err)
		assert.Equal(t, addrA, host)
	}
}
