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
	"errors"
	"sync"

	"github.com/luoyumin/eslgo/command"
)

// A single inbound ESL connection is a serial request/reply channel: replies are
// not multiplexed, so SendCommand holds a write lock for the whole round-trip and
// concurrent commands queue behind each other (head-of-line blocking). Event
// delivery is unaffected (it runs on a separate loop).
//
// Pool removes that head-of-line blocking for command traffic to a SINGLE
// FreeSWITCH by keeping several command connections and dispatching each command
// to the least-busy one. It optionally keeps one dedicated connection for event
// subscription (so events are received once, not once per pooled connection).
// Every connection is a resilient *Conn (keepalive + auto-reconnect + subscription
// replay), so the pool self-heals.

// PoolOptions configures a Pool. The embedded InboundOptions is applied to every
// connection the pool opens (auth, keepalive, heartbeat, reconnect, ...).
type PoolOptions struct {
	InboundOptions
	// CommandConns is the number of connections used for sending commands.
	// Defaults to 4 when <= 0.
	CommandConns int
	// WithEventConn opens one additional, dedicated connection for receiving
	// events (via OnEvent/EnableEvents). Without it, Pool is command-only.
	WithEventConn bool
}

func (o PoolOptions) commandConns() int {
	if o.CommandConns <= 0 {
		return 4
	}
	return o.CommandConns
}

type poolConn struct {
	conn     *Conn
	inflight int // number of in-flight SendCommand calls; guarded by Pool.mu
}

// Pool is a set of resilient inbound connections to one FreeSWITCH: N command
// connections plus an optional dedicated event connection.
type Pool struct {
	address   string
	opts      InboundOptions
	eventConn *Conn

	mu   sync.Mutex // guards cmds[*].inflight
	cmds []*poolConn

	closeOnce sync.Once
}

// NewPool dials and authenticates all connections to a single FreeSWITCH.
// It returns an error (and closes any partially-opened connections) if any
// connection fails to establish.
func NewPool(address string, opts PoolOptions) (*Pool, error) {
	p := &Pool{address: address, opts: opts.InboundOptions}

	for i := 0; i < opts.commandConns(); i++ {
		c, err := opts.InboundOptions.Dial(address)
		if err != nil {
			p.Close()
			return nil, err
		}
		p.cmds = append(p.cmds, &poolConn{conn: c})
	}

	if opts.WithEventConn {
		c, err := opts.InboundOptions.Dial(address)
		if err != nil {
			p.Close()
			return nil, err
		}
		p.eventConn = c
	}

	return p, nil
}

// SendCommand runs cmd on the least-busy command connection and returns its
// reply. Commands to the pool run concurrently across connections, so a slow
// command on one connection does not block commands dispatched to another.
//
// The pool does NOT retry a failed command on another connection (that would
// risk double-executing non-idempotent commands such as originate); a transient
// error during a connection's reconnect window is returned to the caller.
func (p *Pool) SendCommand(ctx context.Context, cmd command.Command) (*RawResponse, error) {
	pc := p.pick()
	if pc == nil {
		return nil, errors.New("pool closed")
	}
	defer p.release(pc)
	return pc.conn.SendCommand(ctx, cmd)
}

// pick atomically selects the least-busy command connection and reserves it (so
// concurrent picks spread across distinct connections instead of piling onto one).
func (p *Pool) pick() *poolConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	var best *poolConn
	for _, pc := range p.cmds {
		if best == nil || pc.inflight < best.inflight {
			best = pc
		}
	}
	if best != nil {
		best.inflight++
	}
	return best
}

func (p *Pool) release(pc *poolConn) {
	p.mu.Lock()
	pc.inflight--
	p.mu.Unlock()
}

// OriginateCall originates a call on the least-busy command connection.
// See Conn.OriginateCall.
func (p *Pool) OriginateCall(ctx context.Context, background bool, aLeg, bLeg Leg, vars map[string]string) (*RawResponse, error) {
	pc := p.pick()
	if pc == nil {
		return nil, errors.New("pool closed")
	}
	defer p.release(pc)
	return pc.conn.OriginateCall(ctx, background, aLeg, bLeg, vars)
}

// EnterpriseOriginateCall originates via the enterprise method on the least-busy
// command connection. See Conn.EnterpriseOriginateCall.
func (p *Pool) EnterpriseOriginateCall(ctx context.Context, background bool, vars map[string]string, bLeg Leg, aLegs ...Leg) (*RawResponse, error) {
	pc := p.pick()
	if pc == nil {
		return nil, errors.New("pool closed")
	}
	defer p.release(pc)
	return pc.conn.EnterpriseOriginateCall(ctx, background, vars, bLeg, aLegs...)
}

// EventConn returns the dedicated event connection, or nil if the pool was
// created without WithEventConn.
func (p *Pool) EventConn() *Conn {
	return p.eventConn
}

// EnableEvents enables events on the dedicated event connection. The
// subscription is remembered and automatically replayed if that connection
// reconnects.
func (p *Pool) EnableEvents(ctx context.Context, format ...string) error {
	if p.eventConn == nil {
		return errors.New("pool has no event connection (set PoolOptions.WithEventConn)")
	}
	return p.eventConn.EnableEvents(ctx, format...)
}

// OnEvent registers a listener for all events on the dedicated event connection.
// Returns the listener ID (usable with the event connection's RemoveEventListener).
func (p *Pool) OnEvent(listener EventListener) (string, error) {
	if p.eventConn == nil {
		return "", errors.New("pool has no event connection (set PoolOptions.WithEventConn)")
	}
	return p.eventConn.RegisterEventListener(EventListenAll, listener), nil
}

// Dedicated opens a fresh, standalone connection to the same FreeSWITCH for a
// caller that wants full isolation — e.g. a long-running synchronous command it
// does not want occupying a pool slot. The caller owns the connection and must
// Close it when done.
func (p *Pool) Dedicated() (*Conn, error) {
	return p.opts.Dial(p.address)
}

// Address returns the FreeSWITCH address this pool connects to.
func (p *Pool) Address() string {
	return p.address
}

// Close closes every connection in the pool.
func (p *Pool) Close() {
	p.closeOnce.Do(func() {
		for _, pc := range p.cmds {
			if pc.conn != nil {
				pc.conn.Close()
			}
		}
		if p.eventConn != nil {
			p.eventConn.Close()
		}
	})
}
