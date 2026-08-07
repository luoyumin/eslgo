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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FreeSWITCH allows variable/header names with characters that Go's strict MIME
// reader rejects (upstream percipia/eslgo#45). Such an event must be parsed, not
// discarded, and the odd-named header must be retrievable.
func TestReadPlainEvent_SpecialCharVariable(t *testing.T) {
	body := []byte("Event-Name: CUSTOM\r\n" +
		"variable_fish,(sticks)~_1: hello\r\n" +
		"variable_normal: ok\r\n\r\n")
	event, err := readPlainEvent(body)
	require.NoError(t, err)
	assert.Equal(t, "CUSTOM", event.GetName())
	assert.Equal(t, "hello", event.GetHeader("variable_fish,(sticks)~_1"))
	assert.Equal(t, "ok", event.GetHeader("variable_normal"))
}

// The lenient parser must still read a Content-Length body.
func TestReadPlainEvent_Body(t *testing.T) {
	body := []byte("Event-Name: CUSTOM\r\nContent-Length: 5\r\n\r\nhello")
	event, err := readPlainEvent(body)
	require.NoError(t, err)
	assert.Equal(t, "CUSTOM", event.GetName())
	assert.Equal(t, "hello", string(event.Body))
}
