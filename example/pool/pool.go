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
	"sync"
	"time"

	"github.com/luoyumin/eslgo"
	"github.com/luoyumin/eslgo/command"
)

// Demonstrates a connection Pool to a single FreeSWITCH. A single ESL connection
// serializes commands (replies are not multiplexed), so a pool of command
// connections lets synchronous commands run concurrently instead of blocking
// behind each other. One dedicated connection receives events (so they arrive
// once, not once per pooled connection).
func main() {
	opts := eslgo.PoolOptions{
		CommandConns:  4,    // parallel command capacity
		WithEventConn: true, // dedicated event connection
	}
	opts.Password = "ClueCon"
	// Every pooled connection is resilient (keepalive + auto-reconnect).
	opts.AutoReconnect = true

	pool, err := eslgo.NewPool("127.0.0.1:8021", opts)
	if err != nil {
		log.Fatalln("error creating pool:", err)
	}
	defer pool.Close()

	// Events arrive on the single dedicated connection.
	_, _ = pool.OnEvent(func(e *eslgo.Event) {
		log.Printf("event: %s", e.GetName())
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = pool.EnableEvents(ctx)
	cancel()

	// Fire many synchronous commands concurrently; the pool spreads them across
	// connections so they don't serialize.
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			res, err := pool.SendCommand(c, command.API{Command: "status"})
			if err != nil {
				log.Printf("command %d failed: %v", n, err)
				return
			}
			log.Printf("command %d ok (%d bytes)", n, len(res.Body))
		}(i)
	}
	wg.Wait()

	// Need full isolation for a long synchronous command? Grab a dedicated
	// connection so it doesn't occupy a pool slot. You own and Close it.
	dc, err := pool.Dedicated()
	if err == nil {
		defer dc.Close()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = dc.SendCommand(ctx2, command.API{Command: "status"})
		cancel2()
	}
}
