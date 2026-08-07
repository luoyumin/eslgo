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
	"sort"
	"sync"
	"sync/atomic"

	"github.com/luoyumin/eslgo/command"
)

// Balancer selects which server a new call is originated on, given the current
// server addresses. Provide one via Cluster.SetBalancer to route by your own
// metrics (capacity, gateway locality, ...). The default is round-robin.
//
// The cluster keeps no per-call or per-server load state itself; any such state
// lives in your Balancer.
type Balancer func(hosts []string) string

// Cluster manages resilient connections to MANY FreeSWITCH servers: one Pool per
// server. It aggregates every server's events into a single host-tagged callback,
// can broadcast a command to all servers, and routes a command to a specific
// server via On(host).
//
// Cluster deliberately does not route by call UUID: the library cannot know which
// server owns a given call without external state. Build a uuid->host map from the
// aggregated OnEvent stream (e.g. on CHANNEL_CREATE) and use On(host) to route.

// BroadcastResult is the per-host outcome of Cluster.Broadcast.
type BroadcastResult struct {
	Response *RawResponse
	Err      error
}

type Cluster struct {
	mu       sync.RWMutex
	pools    map[string]*Pool
	onEvent  func(host string, event *Event)
	balancer Balancer

	rr uint64 // round-robin cursor for the default balancer

	closeOnce sync.Once
}

// NewCluster creates an empty cluster. Add servers with Add.
func NewCluster() *Cluster {
	return &Cluster{pools: make(map[string]*Pool)}
}

// OnEvent sets the aggregated event handler. It receives every event from every
// server's dedicated event connection, tagged with the originating host. Safe to
// call before or after Add.
func (cl *Cluster) OnEvent(fn func(host string, event *Event)) {
	cl.mu.Lock()
	cl.onEvent = fn
	cl.mu.Unlock()
}

func (cl *Cluster) dispatch(host string, event *Event) {
	cl.mu.RLock()
	fn := cl.onEvent
	cl.mu.RUnlock()
	if fn != nil {
		fn(host, event)
	}
}

// Add dials a new server and adds it to the cluster as a Pool. If the pool has a
// dedicated event connection, its events are forwarded to the cluster's OnEvent
// handler tagged with address. Returns an error if the server cannot be reached
// or is already in the cluster.
func (cl *Cluster) Add(address string, opts PoolOptions) error {
	cl.mu.Lock()
	if _, ok := cl.pools[address]; ok {
		cl.mu.Unlock()
		return errors.New("cluster already has server " + address)
	}
	cl.mu.Unlock()

	pool, err := NewPool(address, opts)
	if err != nil {
		return err
	}

	// Forward this server's events into the aggregated handler.
	if pool.EventConn() != nil {
		host := address
		_, _ = pool.OnEvent(func(event *Event) {
			cl.dispatch(host, event)
		})
	}

	cl.mu.Lock()
	// Guard against a concurrent Add of the same address.
	if _, ok := cl.pools[address]; ok {
		cl.mu.Unlock()
		pool.Close()
		return errors.New("cluster already has server " + address)
	}
	cl.pools[address] = pool
	cl.mu.Unlock()
	return nil
}

// EnableEvents enables events on every server that has a dedicated event
// connection. Subscriptions are replayed automatically on reconnect.
func (cl *Cluster) EnableEvents(ctx context.Context, format ...string) error {
	for _, pool := range cl.snapshot() {
		if pool.EventConn() == nil {
			continue
		}
		if err := pool.EnableEvents(ctx, format...); err != nil {
			return err
		}
	}
	return nil
}

// SetBalancer sets the strategy used by OriginateCall to choose a server.
// Passing nil restores the default round-robin.
func (cl *Cluster) SetBalancer(b Balancer) {
	cl.mu.Lock()
	cl.balancer = b
	cl.mu.Unlock()
}

// chooseHost picks a server for a new call: the custom balancer if set, else
// round-robin over the (stably ordered) current servers.
func (cl *Cluster) chooseHost() (string, error) {
	cl.mu.RLock()
	b := cl.balancer
	hosts := make([]string, 0, len(cl.pools))
	for host := range cl.pools {
		hosts = append(hosts, host)
	}
	cl.mu.RUnlock()

	if len(hosts) == 0 {
		return "", errors.New("cluster has no servers")
	}
	if b != nil {
		host := b(hosts)
		if host == "" {
			return "", errors.New("balancer selected no server")
		}
		return host, nil
	}
	sort.Strings(hosts) // stable order for deterministic round-robin
	i := atomic.AddUint64(&cl.rr, 1)
	return hosts[int((i-1)%uint64(len(hosts)))], nil
}

// OriginateCall load-balances a new call across the cluster: it picks a server
// (via the balancer, default round-robin), originates there, and returns the
// chosen host so you can store it and route subsequent commands with On(host).
func (cl *Cluster) OriginateCall(ctx context.Context, background bool, aLeg, bLeg Leg, vars map[string]string) (string, *RawResponse, error) {
	host, err := cl.chooseHost()
	if err != nil {
		return "", nil, err
	}
	pool := cl.On(host)
	if pool == nil {
		return host, nil, errors.New("selected server left the cluster: " + host)
	}
	resp, err := pool.OriginateCall(ctx, background, aLeg, bLeg, vars)
	return host, resp, err
}

// EnterpriseOriginateCall is the enterprise-method counterpart of OriginateCall.
func (cl *Cluster) EnterpriseOriginateCall(ctx context.Context, background bool, vars map[string]string, bLeg Leg, aLegs ...Leg) (string, *RawResponse, error) {
	host, err := cl.chooseHost()
	if err != nil {
		return "", nil, err
	}
	pool := cl.On(host)
	if pool == nil {
		return host, nil, errors.New("selected server left the cluster: " + host)
	}
	resp, err := pool.EnterpriseOriginateCall(ctx, background, vars, bLeg, aLegs...)
	return host, resp, err
}

// On returns the Pool for the given server, or nil if it is not in the cluster.
// Use it to send a command to a specific server: cl.On(host).SendCommand(...).
func (cl *Cluster) On(address string) *Pool {
	cl.mu.RLock()
	defer cl.mu.RUnlock()
	return cl.pools[address]
}

// Hosts returns the addresses of all servers currently in the cluster.
func (cl *Cluster) Hosts() []string {
	cl.mu.RLock()
	defer cl.mu.RUnlock()
	hosts := make([]string, 0, len(cl.pools))
	for host := range cl.pools {
		hosts = append(hosts, host)
	}
	return hosts
}

// Broadcast sends cmd to every server concurrently and returns the per-host
// results keyed by address.
func (cl *Cluster) Broadcast(ctx context.Context, cmd command.Command) map[string]BroadcastResult {
	pools := cl.snapshotMap()
	results := make(map[string]BroadcastResult, len(pools))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for host, pool := range pools {
		wg.Add(1)
		go func(host string, pool *Pool) {
			defer wg.Done()
			resp, err := pool.SendCommand(ctx, cmd)
			mu.Lock()
			results[host] = BroadcastResult{Response: resp, Err: err}
			mu.Unlock()
		}(host, pool)
	}
	wg.Wait()
	return results
}

// Remove closes and removes a server from the cluster.
func (cl *Cluster) Remove(address string) {
	cl.mu.Lock()
	pool := cl.pools[address]
	delete(cl.pools, address)
	cl.mu.Unlock()
	if pool != nil {
		pool.Close()
	}
}

// Close closes every server in the cluster.
func (cl *Cluster) Close() {
	cl.closeOnce.Do(func() {
		for _, pool := range cl.snapshot() {
			pool.Close()
		}
	})
}

func (cl *Cluster) snapshot() []*Pool {
	cl.mu.RLock()
	defer cl.mu.RUnlock()
	pools := make([]*Pool, 0, len(cl.pools))
	for _, pool := range cl.pools {
		pools = append(pools, pool)
	}
	return pools
}

func (cl *Cluster) snapshotMap() map[string]*Pool {
	cl.mu.RLock()
	defer cl.mu.RUnlock()
	pools := make(map[string]*Pool, len(cl.pools))
	for host, pool := range cl.pools {
		pools[host] = pool
	}
	return pools
}
