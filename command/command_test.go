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
package command

import (
	"net/textproto"
	"testing"

	"github.com/stretchr/testify/assert"
)

// FormatHeaderString must not panic on empty headers (previously sliced [:-2]).
func TestFormatHeaderString_Empty(t *testing.T) {
	assert.NotPanics(t, func() {
		assert.Equal(t, "", FormatHeaderString(textproto.MIMEHeader{}))
	})
}

func TestFormatHeaderString_Basic(t *testing.T) {
	headers := textproto.MIMEHeader{}
	headers.Set("call-command", "execute")
	assert.Equal(t, "Call-Command: execute", FormatHeaderString(headers))
}

// Building an otherwise-empty SendMessage must not panic.
func TestSendMessage_EmptyDoesNotPanic(t *testing.T) {
	assert.NotPanics(t, func() {
		s := &SendMessage{UUID: "abc"}
		_ = s.BuildMessage()
	})
}
