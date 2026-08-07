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
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/luoyumin/eslgo/command"
)

// InboundOptions - Used to dial a new inbound ESL connection to FreeSWITCH
type InboundOptions struct {
	Options                    // Generic common options to both Inbound and Outbound Conn
	Network      string        // The network type to use, should always be tcp, tcp4, tcp6.
	Password     string        // The password used to authenticate with FreeSWITCH. Usually ClueCon
	OnDisconnect func()        // Called once when the connection is permanently closed (by us, by FreeSWITCH, or after reconnect gives up). Auto-recovered transient drops do not call it; use OnReconnect for those.
	AuthTimeout  time.Duration // How long to wait for authentication to complete

	// --- Connection health & resilience (all optional, backward compatible) ---

	// TCPKeepAlive sets the OS-level TCP keepalive period. Keepalive detects
	// half-open connections (peer crash / network drop / NAT reclaim with no
	// FIN/RST) so a dead socket eventually surfaces as a read error instead of
	// hanging forever. 0 uses a 30s default; a negative value disables it.
	TCPKeepAlive time.Duration

	// Heartbeat, if > 0, enables an application-level heartbeat: every interval
	// a lightweight `api status` is sent and a reply is expected within
	// HeartbeatTimeout. A missed heartbeat drops the connection (triggering a
	// reconnect if AutoReconnect is set). 0 disables it.
	Heartbeat time.Duration
	// HeartbeatTimeout bounds each heartbeat probe. 0 uses min(Heartbeat, 5s).
	HeartbeatTimeout time.Duration

	// AutoReconnect re-dials and re-authenticates after the connection drops for
	// any reason (disconnect notice, read error, or missed heartbeat). The
	// *Conn you hold stays valid across reconnects, your registered event
	// listeners are preserved, and your subscriptions are automatically replayed.
	AutoReconnect bool
	// ReconnectMinBackoff is the initial delay between reconnect attempts
	// (doubled each failure up to ReconnectMaxBackoff). 0 uses 1s.
	ReconnectMinBackoff time.Duration
	// ReconnectMaxBackoff caps the backoff. 0 uses 30s.
	ReconnectMaxBackoff time.Duration
	// ReconnectMaxAttempts caps reconnect attempts per drop. 0 means unlimited.
	ReconnectMaxAttempts int
	// OnReconnect, if set, is called after each successful reconnect. Your
	// subscriptions are replayed before this runs, so use it for any extra
	// per-connection setup.
	OnReconnect func()
}

// DefaultInboundOptions - The default options used for creating the inbound connection
var DefaultInboundOptions = InboundOptions{
	Options:     DefaultOptions,
	Network:     "tcp",
	Password:    "ClueCon",
	AuthTimeout: 5 * time.Second,
}

// Dial - Connects to FreeSWITCH ESL at the provided address and authenticates with the provided password. onDisconnect is called when the connection is closed either by us, FreeSWITCH, or network error
func Dial(address, password string, onDisconnect func()) (*Conn, error) {
	opts := DefaultInboundOptions
	opts.Password = password
	opts.OnDisconnect = onDisconnect
	return opts.Dial(address)
}

// Dial - Connects to FreeSWITCH ESL on the address with the provided options. Returns the connection and any errors encountered
func (opts InboundOptions) Dial(address string) (*Conn, error) {
	netConn, err := net.Dial(opts.network(), address)
	if err != nil {
		return nil, err
	}
	applyKeepAlive(netConn, opts.keepAlivePeriod())

	c := newConnection(netConn, false, opts.Options)
	c.res = newResilience(address)
	c.onDisconnect = opts.OnDisconnect

	// First auth
	if err := c.authenticate(c.currentSession(), opts); err != nil {
		// Try to gracefully disconnect, we have the wrong password. ExitAndClose
		// fires onDisconnect for us.
		c.ExitAndClose()
		return nil, err
	}
	c.logger.Info("Successfully authenticated %s\n", netConn.RemoteAddr())

	go c.superviseInbound(opts)

	return c, nil
}

// authenticate waits for FreeSWITCH's auth request on the session and replies.
func (c *Conn) authenticate(s *session, opts InboundOptions) error {
	if s == nil {
		return errors.New("connection closed")
	}

	s.responseChanMutex.RLock()
	authReq := s.responseChannels[TypeAuthRequest]
	s.responseChanMutex.RUnlock()

	select {
	case _, ok := <-authReq:
		if !ok {
			return errors.New("connection closed before auth request")
		}
	case <-s.ctx.Done():
		return s.ctx.Err()
	case <-time.After(opts.authTimeout()):
		return errors.New("timed out waiting for auth request")
	}

	authCtx, cancel := context.WithTimeout(s.ctx, opts.authTimeout())
	defer cancel()
	return c.doAuth(s, authCtx, command.Auth{Password: opts.Password})
}

func (c *Conn) doAuth(s *session, ctx context.Context, auth command.Auth) error {
	response, err := s.sendCommand(ctx, auth)
	if err != nil {
		return err
	}
	if !response.IsOk() {
		return fmt.Errorf("failed to auth %#v", response)
	}
	return nil
}

type sessionReason int

const (
	sessionDown sessionReason = iota
	sessionPermanent
)

// superviseInbound is the per-connection supervisor. It watches the current
// session and, on a drop, either reconnects (preserving listeners and replaying
// subscriptions) or permanently closes the connection.
func (c *Conn) superviseInbound(opts InboundOptions) {
	for {
		s := c.currentSession()
		if s == nil {
			return
		}
		switch c.watchSession(s, opts) {
		case sessionPermanent:
			return
		case sessionDown:
			s.close()
			if !opts.AutoReconnect || c.baseCtx.Err() != nil {
				// Permanent close fires onDisconnect via shutdown().
				c.Close()
				return
			}
			if !c.reconnect(opts) {
				c.logger.Warn("Giving up reconnecting to %s\n", c.res.address)
				c.Close()
				return
			}
			// Reconnected: replay subscriptions so events keep flowing, then
			// let the caller do any extra setup (off the supervisor goroutine so
			// a slow callback cannot stall session watching).
			c.replaySubscriptions()
			if opts.OnReconnect != nil {
				go opts.OnReconnect()
			}
		}
	}
}

// watchSession blocks until the given session should end, handling in-band
// re-auth challenges and heartbeats along the way.
func (c *Conn) watchSession(s *session, opts InboundOptions) sessionReason {
	var heartbeatC <-chan time.Time
	if opts.Heartbeat > 0 {
		ticker := time.NewTicker(opts.Heartbeat)
		defer ticker.Stop()
		heartbeatC = ticker.C
	}

	// The session's channels are stable for its lifetime (they are only replaced
	// wholesale on a new session), so capture them once.
	s.responseChanMutex.RLock()
	disconnect := s.responseChannels[TypeDisconnect]
	authReq := s.responseChannels[TypeAuthRequest]
	s.responseChanMutex.RUnlock()

	for {
		select {
		case <-c.baseCtx.Done():
			return sessionPermanent
		case <-s.ctx.Done():
			if c.baseCtx.Err() != nil {
				return sessionPermanent
			}
			return sessionDown
		case _, ok := <-disconnect:
			if !ok {
				if c.baseCtx.Err() != nil {
					return sessionPermanent
				}
				return sessionDown
			}
			c.logger.Info("Disconnect notice from %s\n", c.res.address)
			return sessionDown
		case _, ok := <-authReq:
			if !ok {
				if c.baseCtx.Err() != nil {
					return sessionPermanent
				}
				return sessionDown
			}
			// FreeSWITCH re-challenged for auth on the same connection.
			authCtx, cancel := context.WithTimeout(s.ctx, opts.authTimeout())
			err := c.doAuth(s, authCtx, command.Auth{Password: opts.Password})
			cancel()
			if err != nil {
				c.logger.Warn("Re-auth failed on %s: %v\n", c.res.address, err)
				return sessionDown
			}
			c.logger.Info("Re-authenticated %s\n", c.res.address)
		case <-heartbeatC:
			if err := c.heartbeat(s, opts); err != nil {
				c.logger.Warn("Heartbeat failed on %s: %v\n", c.res.address, err)
				return sessionDown
			}
		}
	}
}

// heartbeat actively probes the connection with a lightweight command.
func (c *Conn) heartbeat(s *session, opts InboundOptions) error {
	ctx, cancel := context.WithTimeout(s.ctx, opts.heartbeatTimeout())
	defer cancel()
	_, err := s.sendCommand(ctx, command.API{Command: "status"})
	return err
}
