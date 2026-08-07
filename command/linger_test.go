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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNoLinger_BuildMessage(t *testing.T) {
	assert.Equal(t, "nolinger", Linger{}.BuildMessage())
}

func TestLinger_BuildMessage(t *testing.T) {
	assert.Equal(t, "linger", Linger{Enabled: true}.BuildMessage())
}

func TestLingerSeconds_BuildMessage(t *testing.T) {
	// Seconds is a time.Duration; it must be emitted as whole seconds, not nanoseconds.
	assert.Equal(t, "linger 30", Linger{Enabled: true, Seconds: 30 * time.Second}.BuildMessage())
}

func TestLingerZeroSeconds_BuildMessage(t *testing.T) {
	// Enabled with a zero duration means linger indefinitely -> bare "linger".
	assert.Equal(t, "linger", Linger{Enabled: true, Seconds: 0}.BuildMessage())
}
