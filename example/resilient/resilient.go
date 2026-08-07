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

// NOTE: illustrative example only — it expects a running FreeSWITCH and is not
// run or verified by the test suite. Treat it as a starting point, not tested code.
package main

import (
	"context"
	"log"
	"time"

	"github.com/luoyumin/eslgo"
)

// Demonstrates a long-lived inbound connection that survives network blips and
// FreeSWITCH restarts: TCP keepalive + application heartbeat + auto-reconnect.
// The *Conn you hold stays valid across reconnects; your event listeners and
// subscriptions are preserved automatically.
func main() {
	opts := eslgo.DefaultInboundOptions
	opts.Password = "ClueCon"
	opts.Heartbeat = 20 * time.Second // active `api status` probe; drops on miss
	opts.AutoReconnect = true         // re-dial + re-auth after any drop
	opts.OnReconnect = func() {
		// Subscriptions are replayed for you; use this for any extra setup/logging.
		log.Println("reconnected to FreeSWITCH")
	}
	opts.OnDisconnect = func() {
		// Fires once, only on permanent close (e.g. you Close(), or reconnect gave up).
		log.Println("connection permanently closed")
	}

	conn, err := opts.Dial("127.0.0.1:8021")
	if err != nil {
		log.Fatalln("error connecting:", err)
	}
	defer conn.ExitAndClose()

	// Subscribe once. After a reconnect this subscription is re-issued
	// automatically — you do not re-subscribe here.
	conn.RegisterEventListener(eslgo.EventListenAll, func(e *eslgo.Event) {
		log.Printf("event: %s", e.GetName())
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = conn.EnableEvents(ctx)
	cancel()

	// Keep running; the connection self-heals underneath.
	select {}
}
