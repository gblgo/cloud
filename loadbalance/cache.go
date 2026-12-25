// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package loadbalance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/gblgo/cloud/discovery"
	"github.com/gblgo/cloud/metadata"
)

func subscribe(ctx context.Context, source discovery.Discovery, name string) (discovery.Watcher, error) {
	w, err := source.Watch(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("cloud: watch %q: %w", name, err)
	}
	if w == nil {
		return nil, fmt.Errorf("cloud: missing watcher for %q", name)
	}
	return w, nil
}

// follow is the sole reader and owner of the watcher. No adapter code runs
// under the lock used by Pick. An ended stream needs a fresh subscription.
func (b *Balancer) follow(ctx context.Context, source discovery.Discovery, w discovery.Watcher) {
	defer close(b.done)
	defer func() {
		if w != nil {
			b.closeErr = w.Close()
		}
	}()

	var delay time.Duration
	for ctx.Err() == nil {
		var err error
		if w == nil {
			w, err = subscribe(ctx, source, b.name)
		}
		var items []metadata.Instance
		if err == nil {
			items, err = w.Next(ctx)
		}
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			next, invalid := newPool(b.name, items)
			b.replace(next, invalid)
			if invalid == nil {
				delay = 0
				continue
			}
		} else {
			b.unavailable(err)
			if w != nil && errors.Is(err, io.EOF) {
				if closeErr := w.Close(); closeErr != nil {
					b.unavailable(errors.Join(err, closeErr))
				}
				w = nil
			}
		}

		// Read a possible recovery event immediately on an open stream.
		// Back off on repeated failures and before reconnecting.
		if delay == 0 {
			delay = 100 * time.Millisecond
			if w != nil {
				continue
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
			delay = min(2*delay, 5*time.Second)
		}
	}
}

func (b *Balancer) unavailable(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failure == nil {
		b.expires = time.Now().Add(b.maxStale)
	}
	b.failure = err
}

func (b *Balancer) replace(next pool, invalid error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cancel == nil {
		return
	}
	// Keep the rotation across identical updates, including recovery after
	// a transient error. A new set starts its own rotation.
	next.resume(&b.pool)
	b.pool = next
	b.failure = invalid
	b.expires = time.Time{}
}
