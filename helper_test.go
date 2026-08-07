/*
 * Copyright (c) 2020 Percipia
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Contributor(s):
 * Andrew Querol <aquerol@percipia.com>
 * luoyumin <https://github.com/luoyumin>
 */
package eslgo

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// buildEventFrame wraps an event-plain body in a full ESL frame with the
// correct Content-Length, as FreeSWITCH would send it.
func buildEventFrame(body string) []byte {
	return []byte(fmt.Sprintf("Content-Length: %d\r\nContent-Type: text/event-plain\r\n\r\n%s", len(body), body))
}

// TestWaitForDTMF drives a real DTMF event through the receive/event loop and
// ensures WaitForDTMF returns the digit. It also guards against the previous
// bug where the listener panicked with "send on closed channel".
func TestWaitForDTMF(t *testing.T) {
	server, client := net.Pipe()
	connection := newConnection(client, false, DefaultOptions)
	defer connection.Close()
	defer server.Close()
	defer client.Close()

	const uuid = "test-uuid"
	body := "Event-Name: DTMF\r\nUnique-ID: " + uuid + "\r\nDTMF-Digit: 5\r\n\r\n"

	// Send the event slightly after WaitForDTMF has registered its listener.
	go func() {
		time.Sleep(100 * time.Millisecond)
		_, _ = server.Write(buildEventFrame(body))
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	digit, err := connection.WaitForDTMF(ctx, uuid)
	assert.NoError(t, err)
	assert.Equal(t, byte('5'), digit)
}

// TestWaitForDTMF_Timeout ensures we honour context cancellation when no DTMF
// event arrives.
func TestWaitForDTMF_Timeout(t *testing.T) {
	server, client := net.Pipe()
	connection := newConnection(client, false, DefaultOptions)
	defer connection.Close()
	defer server.Close()
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := connection.WaitForDTMF(ctx, "no-such-uuid")
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}
