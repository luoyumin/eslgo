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
package main

import (
	"context"
	"log"
	"time"

	"github.com/luoyumin/eslgo"
	"github.com/luoyumin/eslgo/command"
)

// Demonstrates a Cluster over several FreeSWITCH servers: one resilient Pool per
// server, every server's events aggregated into one host-tagged callback, plus
// broadcast and targeted (per-host) command routing.
func main() {
	servers := []string{"10.0.0.1:8021", "10.0.0.2:8021"}

	poolOpts := eslgo.PoolOptions{CommandConns: 4, WithEventConn: true}
	poolOpts.Password = "ClueCon"
	poolOpts.AutoReconnect = true

	cl := eslgo.NewCluster()
	defer cl.Close()

	// Aggregated events from every server, tagged with the originating host.
	// Tip: build a uuid->host map here (e.g. on CHANNEL_CREATE) to route later.
	cl.OnEvent(func(host string, e *eslgo.Event) {
		log.Printf("[%s] event: %s", host, e.GetName())
	})

	for _, addr := range servers {
		if err := cl.Add(addr, poolOpts); err != nil {
			log.Printf("skip %s: %v", addr, err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = cl.EnableEvents(ctx)

	// Broadcast a command to every server.
	for host, res := range cl.Broadcast(ctx, command.API{Command: "status"}) {
		if res.Err != nil {
			log.Printf("[%s] broadcast error: %v", host, res.Err)
			continue
		}
		log.Printf("[%s] status: %d bytes", host, len(res.Response.Body))
	}

	// Route a command to a specific server.
	if pool := cl.On(servers[0]); pool != nil {
		_, _ = pool.SendCommand(ctx, command.API{
			Command:    "originate",
			Arguments:  "user/100 &playback(misc/ivr-to_hear_screaming_monkeys.wav)",
			Background: true,
		})
	}

	select {}
}
