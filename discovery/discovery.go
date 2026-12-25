// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

// Package discovery defines service lookup and subscription contracts.
package discovery

import (
	"context"

	"github.com/gblgo/cloud/metadata"
)

// Discovery resolves a service name within the adapter's configured scope.
// Each successful lookup or update supplies a complete snapshot owned by
// the caller, including the metadata maps. A successful empty result clears
// all known endpoints. A failure must return an error and no snapshot.
type Discovery interface {
	// GetInstances returns the current instances for service. The context
	// bounds this lookup, including any network calls.
	GetInstances(ctx context.Context, service string) ([]metadata.Instance, error)

	// Watch subscribes to service. The context bounds setup. The caller
	// owns the returned subscription and must close it to release resources.
	Watch(ctx context.Context, service string) (Watcher, error)
}

// Watcher delivers snapshots for a single service. Use one reader per watcher.
type Watcher interface {
	// Next first returns the current snapshot, then waits for a change.
	// Implementations may coalesce updates. Canceling ctx interrupts only
	// this wait and returns ctx.Err(). A recoverable source error leaves the
	// watcher usable. Return io.EOF when the subscription ends or is closed.
	Next(ctx context.Context) ([]metadata.Instance, error)

	// Close stops the subscription and unblocks a pending Next. It is safe
	// to call repeatedly and concurrently with Next.
	Close() error
}
