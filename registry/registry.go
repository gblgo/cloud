// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

// Package registry defines how a provider publishes a service instance.
package registry

import (
	"context"

	"github.com/gblgo/cloud/metadata"
)

// Registry publishes instances within the adapter's configured scope.
// Both operations respect cancellation and deadlines. Implementations must
// leave the input untouched and clone any metadata they retain.
type Registry interface {
	// Register publishes a validated, ready endpoint. Repeating the same
	// registration must not create duplicate instances.
	Register(ctx context.Context, instance metadata.Instance) error

	// Deregister removes the original registration before HTTP drains.
	// A failed Register may have reached the server, so this operation
	// must also succeed when the registration is already absent.
	Deregister(ctx context.Context, instance metadata.Instance) error
}
