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
	"bufio"
	"context"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A JSON event payload must be parsed into headers (usable via the Event
// helpers) and its "_body" extracted, just like a plain event.
func TestReadJSONEvent(t *testing.T) {
	body := []byte(`{"Event-Name":"CHANNEL_ANSWER","Unique-ID":"abc-123","_body":"hello"}`)
	event, err := readJSONEvent(body)
	require.NoError(t, err)
	assert.Equal(t, "CHANNEL_ANSWER", event.GetName())
	assert.Equal(t, "abc-123", event.GetHeader("Unique-ID"))
	assert.Equal(t, "hello", string(event.Body))
}

// Malformed JSON returns an error rather than panicking.
func TestReadJSONEvent_Invalid(t *testing.T) {
	assert.NotPanics(t, func() {
		_, err := readJSONEvent([]byte(`{not json`))
		assert.Error(t, err)
	})
}

// End-to-end: subscribe with EnableEvents(ctx, "json") and receive a parsed
// text/event-json event through the real receive/event loop.
func TestEnableEventsJSONPipeline(t *testing.T) {
	addr, stop, _ := startFakeFS(t, func(idx int, c net.Conn, r *bufio.Reader) {
		if !fsAuthOK(c, r) {
			return
		}
		for {
			cmd := fsReadCommand(r)
			if cmd == "" {
				return
			}
			if strings.HasPrefix(cmd, "event") {
				// Confirm we were asked for json, then reply +OK and push a JSON event.
				assert.Contains(t, cmd, "json")
				_, _ = c.Write([]byte("Content-Type: command/reply\r\nReply-Text: +OK\r\n\r\n"))
				jsonBody := `{"Event-Name":"HEARTBEAT","Unique-ID":"u-1"}`
				_, _ = c.Write([]byte("Content-Length: " +
					strconv.Itoa(len(jsonBody)) + "\r\nContent-Type: text/event-json\r\n\r\n" + jsonBody))
			}
		}
	})
	defer stop()

	opts := DefaultInboundOptions
	opts.Password = "x"
	conn, err := opts.Dial(addr)
	require.NoError(t, err)
	defer conn.Close()

	events := make(chan *Event, 4)
	conn.RegisterEventListener(EventListenAll, func(e *Event) { events <- e })

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, conn.EnableEvents(ctx, "json"))

	select {
	case e := <-events:
		assert.Equal(t, "HEARTBEAT", e.GetName())
		assert.Equal(t, "u-1", e.GetHeader("Unique-ID"))
	case <-time.After(3 * time.Second):
		t.Fatal("no JSON event received/parsed")
	}
}
