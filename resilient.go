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
	"context"
	"net"
	"sync"
	"time"

	"github.com/luoyumin/eslgo/command"
)

// resilience carries the per-Conn reconnect/heartbeat state that survives across
// sessions: the target address (for logging/redial) and the list of subscription
// commands to replay after a reconnect so events keep flowing.
type resilience struct {
	address string

	subMu         sync.Mutex
	subscriptions []command.Command
}

func newResilience(address string) *resilience {
	return &resilience{address: address}
}

// recordSubscription remembers subscription-type commands so they can be
// replayed verbatim after a reconnect. This is what keeps FreeSWITCH events
// flowing without the caller having to re-subscribe by hand. Commands that
// produce the same ESL message are only kept once, so repeatedly re-subscribing
// does not grow the replay list without bound.
func (r *resilience) recordSubscription(cmd command.Command) {
	switch cmd.(type) {
	case command.Event, *command.Event,
		command.MyEvents, *command.MyEvents,
		command.Filter, *command.Filter,
		command.DivertEvents, *command.DivertEvents:
		r.subMu.Lock()
		defer r.subMu.Unlock()
		msg := cmd.BuildMessage()
		for _, existing := range r.subscriptions {
			if existing.BuildMessage() == msg {
				return
			}
		}
		r.subscriptions = append(r.subscriptions, cmd)
	}
}

// replaySubscriptions re-sends every recorded subscription on the current
// session. Called right after a successful reconnect, before OnReconnect.
func (c *Conn) replaySubscriptions() {
	s := c.currentSession()
	if s == nil || c.res == nil {
		return
	}
	c.res.subMu.Lock()
	subs := make([]command.Command, len(c.res.subscriptions))
	copy(subs, c.res.subscriptions)
	c.res.subMu.Unlock()

	for _, cmd := range subs {
		ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		_, err := s.sendCommand(ctx, cmd)
		cancel()
		if err != nil {
			c.logger.Warn("Failed to replay subscription %T after reconnect: %v\n", cmd, err)
			return
		}
	}
	if len(subs) > 0 {
		c.logger.Info("Replayed %d subscription(s) after reconnect to %s\n", len(subs), c.res.address)
	}
}

// reconnect re-dials and re-authenticates with exponential backoff. It returns
// true once a fresh authenticated session is installed, or false if the base
// context is cancelled or the attempt cap is reached.
func (c *Conn) reconnect(opts InboundOptions) bool {
	backoff := opts.minBackoff()
	maxBackoff := opts.maxBackoff()

	for attempt := 1; opts.ReconnectMaxAttempts == 0 || attempt <= opts.ReconnectMaxAttempts; attempt++ {
		if c.baseCtx.Err() != nil {
			return false
		}
		c.logger.Info("Reconnecting to %s (attempt %d)\n", c.res.address, attempt)

		var err error
		netConn, derr := net.Dial(opts.network(), c.res.address)
		if derr == nil {
			applyKeepAlive(netConn, opts.keepAlivePeriod())
			s := c.startSession(netConn)
			if aerr := c.authenticate(s, opts); aerr == nil {
				c.logger.Info("Reconnected to %s\n", c.res.address)
				return true
			} else {
				s.close()
				err = aerr
			}
		} else {
			err = derr
		}

		c.logger.Warn("Reconnect attempt %d to %s failed: %v\n", attempt, c.res.address, err)
		if !c.sleep(backoff) {
			return false
		}
		backoff = nextBackoff(backoff, maxBackoff)
	}
	return false
}

// sleep waits for d, returning false if the connection is permanently closed
// (base context cancelled) while waiting.
func (c *Conn) sleep(d time.Duration) bool {
	if d <= 0 {
		return c.baseCtx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return c.baseCtx.Err() == nil
	case <-c.baseCtx.Done():
		return false
	}
}

func nextBackoff(cur, max time.Duration) time.Duration {
	next := cur * 2
	if next > max {
		return max
	}
	return next
}

// applyKeepAlive enables OS-level TCP keepalive with the given period. A period
// <= 0 leaves keepalive off.
func applyKeepAlive(netConn net.Conn, period time.Duration) {
	if period <= 0 {
		return
	}
	if tcp, ok := netConn.(*net.TCPConn); ok {
		_ = tcp.SetKeepAlive(true)
		_ = tcp.SetKeepAlivePeriod(period)
	}
}

// --- InboundOptions defaulting helpers ---

func (opts InboundOptions) network() string {
	if opts.Network == "" {
		return "tcp"
	}
	return opts.Network
}

func (opts InboundOptions) authTimeout() time.Duration {
	if opts.AuthTimeout > 0 {
		return opts.AuthTimeout
	}
	return 5 * time.Second
}

func (opts InboundOptions) heartbeatTimeout() time.Duration {
	if opts.HeartbeatTimeout > 0 {
		return opts.HeartbeatTimeout
	}
	if opts.Heartbeat > 0 && opts.Heartbeat < 5*time.Second {
		return opts.Heartbeat
	}
	return 5 * time.Second
}

// keepAlivePeriod returns the TCP keepalive period: 0 -> 30s default, negative
// -> disabled (0), positive -> as given.
func (opts InboundOptions) keepAlivePeriod() time.Duration {
	if opts.TCPKeepAlive == 0 {
		return 30 * time.Second
	}
	if opts.TCPKeepAlive < 0 {
		return 0
	}
	return opts.TCPKeepAlive
}

func (opts InboundOptions) minBackoff() time.Duration {
	if opts.ReconnectMinBackoff > 0 {
		return opts.ReconnectMinBackoff
	}
	return time.Second
}

func (opts InboundOptions) maxBackoff() time.Duration {
	if opts.ReconnectMaxBackoff > 0 {
		return opts.ReconnectMaxBackoff
	}
	return 30 * time.Second
}
