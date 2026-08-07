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

// A FreeSWITCH event-xml payload must be parsed into headers (usable via the
// Event helpers) and its <body> extracted, just like plain/json events.
func TestReadXMLEvent(t *testing.T) {
	body := []byte(`<event><headers>` +
		`<Event-Name>CHANNEL_ANSWER</Event-Name>` +
		`<Unique-ID>abc-123</Unique-ID>` +
		`</headers><body>hello</body></event>`)
	event, err := readXMLEvent(body)
	require.NoError(t, err)
	assert.Equal(t, "CHANNEL_ANSWER", event.GetName())
	assert.Equal(t, "abc-123", event.GetHeader("Unique-ID"))
	assert.Equal(t, "hello", string(event.Body))
}

// XML entities in values are decoded.
func TestReadXMLEvent_Entities(t *testing.T) {
	body := []byte(`<event><headers><Event-Name>API</Event-Name>` +
		`<Command>a &amp; b</Command></headers></event>`)
	event, err := readXMLEvent(body)
	require.NoError(t, err)
	assert.Equal(t, "a & b", event.GetHeader("Command"))
}

// Malformed XML returns an error rather than panicking.
func TestReadXMLEvent_Invalid(t *testing.T) {
	assert.NotPanics(t, func() {
		_, err := readXMLEvent([]byte(`<event><headers>`))
		assert.Error(t, err)
	})
}

// End-to-end: subscribe with EnableEvents(ctx, "xml") and receive a parsed
// text/event-xml event through the real receive/event loop.
func TestEnableEventsXMLPipeline(t *testing.T) {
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
				assert.Contains(t, cmd, "xml")
				_, _ = c.Write([]byte("Content-Type: command/reply\r\nReply-Text: +OK\r\n\r\n"))
				xmlBody := `<event><headers><Event-Name>HEARTBEAT</Event-Name><Unique-ID>u-1</Unique-ID></headers></event>`
				_, _ = c.Write([]byte("Content-Length: " +
					strconv.Itoa(len(xmlBody)) + "\r\nContent-Type: text/event-xml\r\n\r\n" + xmlBody))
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
	require.NoError(t, conn.EnableEvents(ctx, "xml"))

	select {
	case e := <-events:
		assert.Equal(t, "HEARTBEAT", e.GetName())
		assert.Equal(t, "u-1", e.GetHeader("Unique-ID"))
	case <-time.After(3 * time.Second):
		t.Fatal("no XML event received/parsed")
	}
}
