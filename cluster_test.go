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
