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
	"testing"

	"github.com/stretchr/testify/assert"
)

// A negative Content-Length must be rejected as an error rather than panicking
// in make([]byte, length).
func TestReadPlainEvent_NegativeContentLength(t *testing.T) {
	body := []byte("Event-Name: DTMF\r\nContent-Length: -5\r\n\r\n")
	assert.NotPanics(t, func() {
		_, err := readPlainEvent(body)
		assert.Error(t, err)
	})
}
