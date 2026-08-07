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
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

const testDisconnectNotice = "Content-Type: text/disconnect-notice\r\n\r\n"

// SetCloseDelay should close the outbound connection after the given duration
// (honoured at second granularity). This pins the fix for the previous bug
// where delayClose multiplied the duration by time.Second again, turning a
// sub-second delay into days (i.e. effectively never closing).
func TestSetCloseDelay_DelaysClose(t *testing.T) {
	server, client := net.Pipe()
	conn := newConnection(client, true, DefaultOptions)
	defer server.Close()

	const delay = 400 * time.Millisecond
	conn.SetCloseDelay(delay)
	go conn.dummyLoop()

	// Trigger the disconnect.
	start := time.Now()
	go func() { _, _ = server.Write([]byte(testDisconnectNotice)) }()

	// It must NOT be closed well before the delay elapses.
	select {
	case <-conn.runningContext.Done():
		t.Fatalf("connection closed too early after %s (delay was %s)", time.Since(start), delay)
	case <-time.After(delay / 2):
	}

	// It MUST be closed a bit after the delay elapses.
	select {
	case <-conn.runningContext.Done():
		elapsed := time.Since(start)
		assert.GreaterOrEqual(t, elapsed, delay/2, "closed earlier than expected")
		t.Logf("connection closed after %s (delay was %s)", elapsed, delay)
	case <-time.After(3 * time.Second):
		t.Fatal("connection did not close within the delay window (regression: closeDelay scaled wrong?)")
	}
}

// A zero close-delay closes essentially immediately on disconnect.
func TestSetCloseDelay_ZeroClosesPromptly(t *testing.T) {
	server, client := net.Pipe()
	conn := newConnection(client, true, DefaultOptions)
	defer server.Close()

	conn.SetCloseDelay(0)
	go conn.dummyLoop()
	go func() { _, _ = server.Write([]byte(testDisconnectNotice)) }()

	select {
	case <-conn.runningContext.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("connection did not close promptly with zero delay")
	}
}
