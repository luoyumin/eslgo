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
package eslgo_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/luoyumin/eslgo"
	"github.com/luoyumin/eslgo/command"
)

// Connect to FreeSWITCH as an inbound client and originate a call.
func ExampleDial() {
	conn, err := eslgo.Dial("127.0.0.1:8021", "ClueCon", func() {
		fmt.Println("disconnected")
	})
	if err != nil {
		log.Fatalln("connect:", err)
	}
	defer conn.ExitAndClose()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Background originate; the result arrives as a BACKGROUND_JOB event.
	res, err := conn.OriginateCall(ctx, true,
		eslgo.Leg{CallURL: "user/100"},
		eslgo.Leg{CallURL: "&playback(misc/ivr-to_hear_screaming_monkeys.wav)"},
		nil,
	)
	fmt.Println("originated:", res, err)
}

// A long-lived inbound client that survives network blips and FreeSWITCH
// restarts: TCP keepalive + heartbeat + transparent auto-reconnect. The *Conn
// stays valid across reconnects and subscriptions are replayed automatically.
func ExampleInboundOptions_reconnect() {
	opts := eslgo.DefaultInboundOptions
	opts.Password = "ClueCon"
	opts.Heartbeat = 20 * time.Second
	opts.AutoReconnect = true
	opts.OnReconnect = func() { log.Println("reconnected") }

	conn, err := opts.Dial("127.0.0.1:8021")
	if err != nil {
		log.Fatalln("connect:", err)
	}
	defer conn.ExitAndClose()

	// Subscribe once; after a reconnect this is replayed for you.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = conn.EnableEvents(ctx)
	cancel()

	conn.RegisterEventListener(eslgo.EventListenAll, func(e *eslgo.Event) {
		fmt.Println("event:", e.GetName())
	})
	select {}
}

// Subscribe to events in JSON format. Plain, JSON and XML are all parsed into
// the same *eslgo.Event, so the listener is identical regardless of format.
func ExampleConn_EnableEvents_json() {
	conn, err := eslgo.Dial("127.0.0.1:8021", "ClueCon", func() {})
	if err != nil {
		log.Fatalln("connect:", err)
	}
	defer conn.ExitAndClose()

	conn.RegisterEventListener(eslgo.EventListenAll, func(e *eslgo.Event) {
		fmt.Println(e.GetName(), e.GetHeader("Unique-ID"))
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = conn.EnableEvents(ctx, "json") // or "xml", or "" / "plain"
}

// Run an outbound ESL server: FreeSWITCH connects to us (via the dialplan
// `socket` application) and each connection is handled here.
func ExampleListenAndServe() {
	handler := func(ctx context.Context, conn *eslgo.Conn, connectResponse *eslgo.RawResponse) {
		conn.SetCloseDelay(30 * time.Second) // keep the socket open 30s after disconnect
		res, err := conn.OriginateCall(ctx, false,
			eslgo.Leg{CallURL: "user/100"},
			eslgo.Leg{CallURL: "&park()"},
			nil,
		)
		fmt.Println("originated:", res, err)
	}
	log.Fatalln(eslgo.ListenAndServe(":8084", handler))
}

// A connection pool to one FreeSWITCH lets synchronous commands run
// concurrently instead of serializing on a single connection. One dedicated
// connection receives events (delivered once, not per connection).
func ExampleNewPool() {
	opts := eslgo.PoolOptions{CommandConns: 4, WithEventConn: true}
	opts.Password = "ClueCon"
	opts.AutoReconnect = true

	pool, err := eslgo.NewPool("127.0.0.1:8021", opts)
	if err != nil {
		log.Fatalln("pool:", err)
	}
	defer pool.Close()

	_, _ = pool.OnEvent(func(e *eslgo.Event) { fmt.Println("event:", e.GetName()) })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = pool.EnableEvents(ctx)

	// Dispatched to the least-busy command connection.
	res, err := pool.SendCommand(ctx, command.API{Command: "status"})
	fmt.Println("status:", res, err)

	// Or grab an isolated connection for a long synchronous command.
	conn, err := pool.Dedicated()
	if err == nil {
		defer conn.Close()
	}
}

// A cluster spreads calls across several FreeSWITCH servers, aggregates their
// events into one host-tagged callback, and returns the chosen host from
// OriginateCall so later commands can be routed with On(host).
func ExampleCluster() {
	opts := eslgo.PoolOptions{CommandConns: 4, WithEventConn: true}
	opts.Password = "ClueCon"
	opts.AutoReconnect = true

	cl := eslgo.NewCluster()
	defer cl.Close()

	cl.OnEvent(func(host string, e *eslgo.Event) {
		fmt.Printf("[%s] %s\n", host, e.GetName())
	})
	_ = cl.Add("10.0.0.1:8021", opts)
	_ = cl.Add("10.0.0.2:8021", opts)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = cl.EnableEvents(ctx)

	// Load-balanced originate returns the host that took the call.
	host, _, err := cl.OriginateCall(ctx, true,
		eslgo.Leg{CallURL: "user/100"},
		eslgo.Leg{CallURL: "&park()"},
		nil,
	)
	if err == nil {
		// Route this call's later commands to the same server.
		_, _ = cl.On(host).SendCommand(ctx, command.API{Command: "status"})
	}
}
