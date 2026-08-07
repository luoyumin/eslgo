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
	"net/textproto"
	"strings"
	"testing"
	"time"

	"github.com/luoyumin/eslgo/command"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readESLHeader parses valid and special-character header names, and skips a
// line with no colon instead of aborting the block.
func TestReadESLHeader(t *testing.T) {
	raw := "Event-Name: CUSTOM\r\n" +
		"variable_fish,(sticks)~_1: yes\r\n" +
		"a line with no colon\r\n" +
		"Unique-ID: u-1\r\n\r\n"
	h, err := readESLHeader(textproto.NewReader(bufio.NewReader(strings.NewReader(raw))))
	require.NoError(t, err)
	assert.Equal(t, "CUSTOM", h.Get("Event-Name"))
	assert.Equal(t, "u-1", h.Get("Unique-ID"))
	assert.Equal(t, "yes", h.Get("variable_fish,(sticks)~_1"))
}

// readResponse (used for every ESL frame, incl. the outbound connect reply that
// carries all channel variables as headers) must not drop a message that has a
// special-character header name.
func TestReadResponse_SpecialCharHeader(t *testing.T) {
	server, client := net.Pipe()
	connection := newConnection(client, false, DefaultOptions)
	defer connection.Close()
	defer server.Close()
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	go func() {
		serverReader := bufio.NewReader(server)
		_, _ = serverReader.ReadString('\r') // consume the command we sent
		_, _ = server.Write([]byte("Content-Type: command/reply\r\n" +
			"Reply-Text: +OK\r\n" +
			"variable_fish,(sticks)~_1: yes\r\n\r\n"))
	}()

	resp, err := connection.SendCommand(ctx, command.API{Command: "status"})
	require.NoError(t, err)
	assert.True(t, resp.IsOk())
	assert.Equal(t, "yes", resp.GetHeader("variable_fish,(sticks)~_1"))
}
