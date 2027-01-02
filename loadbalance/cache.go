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

var errWatcherPanic = errors.New("cloud: discovery adapter panicked")

// Watch, Next and Close run in the caller or our background worker. A
// panicking adapter must not strand its subscription or kill that worker.
// Check completion explicitly for GODEBUG=panicnil=1.
func watchCall(stage string, fn func() error) (err error) {
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = fmt.Errorf("%w during %s", errWatcherPanic, stage)
		}
	}()
	err = fn()
	completed = true
	return err
}

func nextSnapshot(ctx context.Context, w discovery.Watcher) ([]metadata.Instance, error) {
	var items []metadata.Instance
	err := watchCall("Next", func() error {
		var err error
		items, err = w.Next(ctx)
		return err
	})
	return items, err
}

func subscribe(ctx context.Context, source discovery.Discovery, name string) (discovery.Watcher, error) {
	var w discovery.Watcher
	err := watchCall("Watch", func() error {
		var err error
		w, err = source.Watch(ctx, name)
		return err
	})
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
			b.closeErr = watchCall("Close", w.Close)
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
			items, err = nextSnapshot(ctx, w)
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
			// A panicking stream has no reliable state left. Use the same
			// bounded backoff and stale-data policy as an ended stream.
			if w != nil && (errors.Is(err, io.EOF) || errors.Is(err, errWatcherPanic)) {
				if closeErr := watchCall("Close", w.Close); closeErr != nil {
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
