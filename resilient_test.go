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
	"time"

	"github.com/luoyumin/eslgo/command"
	"github.com/stretchr/testify/assert"
)

func TestNextBackoff(t *testing.T) {
	assert.Equal(t, 2*time.Second, nextBackoff(1*time.Second, 30*time.Second))
	assert.Equal(t, 16*time.Second, nextBackoff(8*time.Second, 30*time.Second))
	assert.Equal(t, 30*time.Second, nextBackoff(20*time.Second, 30*time.Second)) // capped
}

func TestInboundOptionDefaults(t *testing.T) {
	// keepalive: 0 -> 30s default, negative -> disabled, positive -> as given
	assert.Equal(t, 30*time.Second, InboundOptions{}.keepAlivePeriod())
	assert.Equal(t, time.Duration(0), InboundOptions{TCPKeepAlive: -1}.keepAlivePeriod())
	assert.Equal(t, 10*time.Second, InboundOptions{TCPKeepAlive: 10 * time.Second}.keepAlivePeriod())

	// heartbeat timeout defaulting
	assert.Equal(t, 5*time.Second, InboundOptions{}.heartbeatTimeout())
	assert.Equal(t, 2*time.Second, InboundOptions{Heartbeat: 2 * time.Second}.heartbeatTimeout())
	assert.Equal(t, 3*time.Second, InboundOptions{HeartbeatTimeout: 3 * time.Second}.heartbeatTimeout())

	// backoff defaulting
	assert.Equal(t, time.Second, InboundOptions{}.minBackoff())
	assert.Equal(t, 30*time.Second, InboundOptions{}.maxBackoff())
	assert.Equal(t, 5*time.Second, InboundOptions{AuthTimeout: 5 * time.Second}.authTimeout())
}

// recordSubscription must remember event/filter subscriptions (for replay) and
// ignore everything else.
func TestRecordSubscription(t *testing.T) {
	r := &resilience{}
	r.recordSubscription(command.API{Command: "status"})                                           // not a subscription
	r.recordSubscription(command.Exit{})                                                           // not a subscription
	r.recordSubscription(command.Event{Format: "plain", Listen: []string{"all"}})                  // subscription
	r.recordSubscription(command.MyEvents{Format: "plain"})                                        // subscription
	r.recordSubscription(command.Filter{EventHeader: "Event-Name", FilterValue: "CHANNEL_ANSWER"}) // subscription
	assert.Len(t, r.subscriptions, 3)
}

// Re-recording a subscription that produces the same ESL message must not grow
// the replay list.
func TestRecordSubscriptionDedup(t *testing.T) {
	r := &resilience{}
	sub := command.Event{Format: "plain", Listen: []string{"all"}}
	r.recordSubscription(sub)
	r.recordSubscription(sub)
	r.recordSubscription(command.Event{Format: "plain", Listen: []string{"all"}})
	assert.Len(t, r.subscriptions, 1)
}
