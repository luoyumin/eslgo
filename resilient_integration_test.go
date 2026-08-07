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
	"testing"
	"time"

	"github.com/luoyumin/eslgo/command"
	"github.com/stretchr/testify/require"
)

// A heartbeat must keep a healthy connection alive, not kill it.
func TestIntegrationHeartbeatKeepsAlive(t *testing.T) {
	opts := DefaultInboundOptions
	opts.Password = itPassword()
	opts.Heartbeat = 1 * time.Second

	conn, err := opts.Dial(itAddr())
	require.NoError(t, err)
	defer conn.Close()

	// Let several heartbeats fire.
	time.Sleep(3500 * time.Millisecond)

	// The connection must still be usable.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := conn.SendCommand(ctx, command.API{Command: "status"})
	require.NoError(t, err, "connection died despite healthy heartbeats")
	require.NotEmpty(t, res.Body)
}

// The marquee test for the feature: after a forced network drop, the SAME *Conn
// must reconnect, replay its subscriptions, and keep delivering events to the
// listeners registered before the drop — i.e. no subscription/listener loss.
func TestIntegrationReconnectPreservesEventsAndListeners(t *testing.T) {
	reconnected := make(chan struct{}, 4)

	opts := DefaultInboundOptions
	opts.Password = itPassword()
	opts.AutoReconnect = true
	opts.ReconnectMinBackoff = 200 * time.Millisecond
	opts.OnReconnect = func() {
		select {
		case reconnected <- struct{}{}:
		default:
		}
	}

	conn, err := opts.Dial(itAddr())
	require.NoError(t, err)
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, conn.EnableEvents(ctx))

	events := make(chan struct{}, 32)
	conn.RegisterEventListener(EventListenAll, func(e *Event) {
		if e.GetName() == "BACKGROUND_JOB" {
			select {
			case events <- struct{}{}:
			default:
			}
		}
	})

	fireAndWait := func(what string) {
		// drain any stale signals
		for {
			select {
			case <-events:
				continue
			default:
			}
			break
		}
		c2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel2()
		_, err := conn.SendCommand(c2, command.API{Command: "status", Background: true})
		require.NoError(t, err, what)
		select {
		case <-events:
		case <-time.After(8 * time.Second):
			t.Fatalf("%s: no BACKGROUND_JOB event received", what)
		}
	}

	// Events flow before the drop.
	fireAndWait("before drop")

	// Force a network drop by closing the underlying socket out from under us.
	s := conn.currentSession()
	require.NotNil(t, s)
	_ = s.conn.Close()

	// The supervisor should reconnect on the same *Conn.
	select {
	case <-reconnected:
	case <-time.After(15 * time.Second):
		t.Fatal("connection did not reconnect after forced drop")
	}

	// Same conn, same listener, replayed subscription -> events must flow again.
	fireAndWait("after reconnect")
}
