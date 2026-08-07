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
	"net"
	"os"
	"testing"
	"time"

	"github.com/luoyumin/eslgo/command"
	"github.com/stretchr/testify/require"
)

// End-to-end outbound test: FreeSWITCH dials extension 9990 which runs
//
//	<action application="socket" data="127.0.0.1:9091 async full"/>
//
// connecting back to our listener. We then send `linger 2` and verify FS
// accepts it (+OK), proving the outbound path and the linger command wire
// format against a real FreeSWITCH.
//
// Requires a dialplan extension 9990 in the "default" context socketing to
// 127.0.0.1:9091 (override the socket port with ESL_OUTBOUND_ADDR).
func TestIntegrationOutboundLinger(t *testing.T) {
	listenAddr := "127.0.0.1:9091"
	if v := os.Getenv("ESL_OUTBOUND_ADDR"); v != "" {
		listenAddr = v
	}

	ln, err := net.Listen("tcp", listenAddr)
	require.NoError(t, err, "failed to listen for the outbound socket")
	defer ln.Close()

	type result struct {
		resp *RawResponse
		err  error
	}
	got := make(chan result, 1)

	// Accept the connection FreeSWITCH makes back to us and run a handler.
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		conn := newConnection(c, true, DefaultOptions)
		go conn.dummyLoop()
		conn.outboundHandle(func(ctx context.Context, conn *Conn, resp *RawResponse) {
			lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			r, err := conn.SendCommand(lctx, command.Linger{Enabled: true, Seconds: 2 * time.Second})
			cancel()
			got <- result{resp: r, err: err}
		}, 25*time.Millisecond, 5*time.Second)
	}()

	// Trigger the call from an inbound connection.
	inbound := itDial(t)
	defer inbound.ExitAndClose()

	octx, ocancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer ocancel()
	_, err = inbound.SendCommand(octx, command.API{
		Command:    "originate",
		Arguments:  "loopback/9990/default &park()",
		Background: true,
	})
	require.NoError(t, err)

	select {
	case res := <-got:
		require.NoError(t, res.err, "sending linger failed")
		require.NotNil(t, res.resp)
		t.Logf("FreeSWITCH connected back and replied to `linger 2`:\n%s", res.resp)
		require.True(t, res.resp.IsOk(), "FreeSWITCH rejected the linger command: %s", res.resp.GetReply())
	case <-time.After(20 * time.Second):
		t.Fatal("FreeSWITCH did not connect back to our outbound socket in time " +
			"(check that ext 9990 sockets to a host:port reachable from FreeSWITCH, and the firewall allows it)")
	}
}
