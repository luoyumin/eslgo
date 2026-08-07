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
	"github.com/stretchr/testify/assert"
	"testing"
)

func TestNoLinger_BuildMessage(t *testing.T) {
	assert.Equal(t, "nolinger", Linger{}.BuildMessage())
}

func TestLinger_BuildMessage(t *testing.T) {
	assert.Equal(t, "linger", Linger{Enabled: true}.BuildMessage())
}

func TestLingerSeconds_BuildMessage(t *testing.T) {
	assert.Equal(t, "linger 30", Linger{Enabled: true, Seconds: 30}.BuildMessage())
}

func TestLingerZeroSeconds_BuildMessage(t *testing.T) {
	// Enabled with Seconds == 0 means linger indefinitely -> bare "linger".
	assert.Equal(t, "linger", Linger{Enabled: true, Seconds: 0}.BuildMessage())
}
