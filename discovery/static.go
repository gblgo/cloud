// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package discovery

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/gblgo/cloud/internal/service"
	"github.com/gblgo/cloud/metadata"
)

// NewStatic validates and copies a fixed list of instances. Lookups preserve
// input order within each service. An unknown service has an empty snapshot.
func NewStatic(instances ...metadata.Instance) (Discovery, error) {
	s := make(static)
	for i, instance := range instances {
		if err := instance.Validate(); err != nil {
			return nil, fmt.Errorf("cloud: static instance %d: %w", i, err)
		}
		s[instance.Name] = append(s[instance.Name], instance.Clone())
	}
	return s, nil
}

type static map[string][]metadata.Instance

func (s static) GetInstances(ctx context.Context, name string) ([]metadata.Instance, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := service.ValidateName(name); err != nil {
		return nil, err
	}
	items := s[name]
	result := make([]metadata.Instance, len(items))
	for i, item := range items {
		result[i] = item.Clone()
	}
	return result, nil
}

func (s static) Watch(ctx context.Context, name string) (Watcher, error) {
	first, err := s.GetInstances(ctx, name)
	if err != nil {
		return nil, err
	}
	return &staticWatcher{first: first, done: make(chan struct{})}, nil
}

type staticWatcher struct {
	// A non-nil slice delivers the initial snapshot even for an empty service.
	first []metadata.Instance
	done  chan struct{}
	once  sync.Once
}

func (w *staticWatcher) Next(ctx context.Context) ([]metadata.Instance, error) {
	select {
	case <-w.done:
		return nil, io.EOF
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if w.first != nil {
		items := w.first
		w.first = nil
		return items, nil
	}
	select {
	case <-w.done:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (w *staticWatcher) Close() error {
	w.once.Do(func() { close(w.done) })
	return nil
}
