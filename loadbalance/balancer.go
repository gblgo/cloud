// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

// Package loadbalance selects service instances from local discovery snapshots.
package loadbalance

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/gblgo/cloud/discovery"
	"github.com/gblgo/cloud/internal/service"
	"github.com/gblgo/cloud/metadata"
)

var (
	// ErrNoInstances means discovery succeeded but no healthy instance remains.
	ErrNoInstances = errors.New("cloud: no healthy instances")
	// ErrClosed means the balancer has stopped watching its service.
	ErrClosed = errors.New("cloud: balancer closed")
)

// Balancer owns one subscription and its local snapshot. Share it across
// concurrent requests for the same service. Do not copy it after creation.
type Balancer struct {
	name     string
	maxStale time.Duration

	mu      sync.Mutex
	pool    pool
	failure error
	expires time.Time
	cancel  context.CancelFunc

	done     chan struct{}
	closeErr error // published by closing done
}

// New subscribes to name and waits for the first snapshot, which may be empty.
// The context bounds initialization only. Close the balancer when finished.
//
// During a discovery outage, maxStale bounds reuse of the previous snapshot
// from the first failure. Zero disables reuse. An explicit empty update or
// an invalid snapshot always stops routing to the previous instances.
func New(ctx context.Context, source discovery.Discovery, name string, maxStale time.Duration) (*Balancer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if source == nil {
		return nil, errors.New("cloud: missing discovery source")
	}
	if err := service.ValidateName(name); err != nil {
		return nil, err
	}
	if maxStale < 0 {
		return nil, errors.New("cloud: maxStale must be nonnegative")
	}
	w, err := subscribe(ctx, source, name)
	if err != nil {
		return nil, err
	}
	items, err := nextSnapshot(ctx, w)
	var first pool
	if err == nil {
		first, err = newPool(name, items)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("cloud: initial snapshot for %q: %w", name, err), watchCall("Close", w.Close))
	}

	lifetime, cancel := context.WithCancel(context.Background())
	b := &Balancer{
		name: name, maxStale: maxStale, pool: first,
		cancel: cancel, done: make(chan struct{}),
	}
	go b.follow(lifetime, source, w)
	return b, nil
}

// Pick returns a caller-owned instance without contacting discovery.
// Equal weights use round robin. Unequal weights use smooth weighted round robin.
func (b *Balancer) Pick(ctx context.Context) (metadata.Instance, error) {
	return b.pick(ctx, true)
}

// PickEndpoint follows the same rotation as Pick but omits the mutable
// metadata map. HTTP transports only need the endpoint fields.
func (b *Balancer) PickEndpoint(ctx context.Context) (metadata.Instance, error) {
	return b.pick(ctx, false)
}

// The pool owns immutable maps. Clone outside the lock only for callers
// requesting metadata, and never let a borrowed map escape.
func (b *Balancer) pick(ctx context.Context, withMetadata bool) (metadata.Instance, error) {
	b.mu.Lock()
	if err := ctx.Err(); err != nil {
		b.mu.Unlock()
		return metadata.Instance{}, err
	}
	count, err := b.status()
	if count == 0 {
		b.mu.Unlock()
		if err == nil {
			err = ErrNoInstances
		}
		return metadata.Instance{}, err
	}
	item := b.pool.next()
	b.mu.Unlock()
	if !withMetadata {
		item.Metadata = nil
	} else if item.Metadata != nil {
		item = item.Clone()
	}
	return item, nil
}

// Status reports the number of selectable instances and the last discovery
// error. A positive count with an error indicates temporary use of stale data.
func (b *Balancer) Status() (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.status()
}

// status runs with mu held. No timer or remote call is needed on a healthy pick.
func (b *Balancer) status() (int, error) {
	if b.cancel == nil {
		return 0, ErrClosed
	}
	if b.failure != nil && len(b.pool.items) > 0 && !time.Now().Before(b.expires) {
		b.pool = pool{}
	}
	return len(b.pool.items), b.failure
}

// Close stops selection, cancels pending discovery work and waits for the
// watcher to close. Concurrent callers receive the same cleanup result.
func (b *Balancer) Close() error {
	b.mu.Lock()
	if b.cancel != nil {
		b.cancel()
		b.cancel = nil
		b.pool = pool{}
	}
	b.mu.Unlock()
	if b.done != nil {
		<-b.done
	}
	return b.closeErr
}
