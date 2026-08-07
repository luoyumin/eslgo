//go:build integration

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

func itPoolOptions() PoolOptions {
	opts := PoolOptions{CommandConns: 3, WithEventConn: true}
	opts.Password = itPassword()
	return opts
}

// Pool against a live FreeSWITCH: concurrent commands all succeed and the
// dedicated event connection delivers events.
func TestIntegrationPool(t *testing.T) {
	pool, err := NewPool(itAddr(), itPoolOptions())
	require.NoError(t, err)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, pool.EnableEvents(ctx))

	events := make(chan struct{}, 64)
	_, err = pool.OnEvent(func(e *Event) {
		if e.GetName() == "BACKGROUND_JOB" {
			select {
			case events <- struct{}{}:
			default:
			}
		}
	})
	require.NoError(t, err)

	// Fire several commands concurrently through the pool.
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			res, err := pool.SendCommand(c, command.API{Command: "status", Background: true})
			assert.NoError(t, err)
			if res != nil {
				assert.True(t, res.IsOk())
			}
		}()
	}
	wg.Wait()

	select {
	case <-events:
	case <-time.After(8 * time.Second):
		t.Fatal("no BACKGROUND_JOB event via the pool's event connection")
	}

	// Dedicated connection also works.
	dc, err := pool.Dedicated()
	require.NoError(t, err)
	defer dc.Close()
	res, err := dc.SendCommand(ctx, command.API{Command: "status"})
	require.NoError(t, err)
	assert.NotEmpty(t, res.Body) // `api status` returns status text, not "+OK"
}

// Cluster against a live FreeSWITCH (single host; multi-host aggregation is
// covered deterministically by the fake-FS unit test).
func TestIntegrationCluster(t *testing.T) {
	cl := NewCluster()
	defer cl.Close()

	gotEvent := make(chan string, 8)
	cl.OnEvent(func(host string, e *Event) {
		if e.GetName() == "BACKGROUND_JOB" {
			select {
			case gotEvent <- host:
			default:
			}
		}
	})

	require.NoError(t, cl.Add(itAddr(), itPoolOptions()))
	assert.ElementsMatch(t, []string{itAddr()}, cl.Hosts())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, cl.EnableEvents(ctx))

	// Broadcast reaches the server.
	results := cl.Broadcast(ctx, command.API{Command: "status"})
	require.Len(t, results, 1)
	require.NoError(t, results[itAddr()].Err)
	assert.NotEmpty(t, results[itAddr()].Response.Body) // `api status` returns status text

	// Targeted routing generates an event that comes back host-tagged.
	_, err := cl.On(itAddr()).SendCommand(ctx, command.API{Command: "status", Background: true})
	require.NoError(t, err)
	select {
	case host := <-gotEvent:
		assert.Equal(t, itAddr(), host)
	case <-time.After(8 * time.Second):
		t.Fatal("no host-tagged event from the cluster")
	}
}
