// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package client

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/gblgo/cloud/discovery"
	"github.com/gblgo/cloud/loadbalance"
	"github.com/gblgo/cloud/metadata"
	"github.com/gblgo/gbl/boot"
)

// Picker selects one endpoint per HTTP attempt. Pick must be safe for
// concurrent use. Close releases the subscription before the SDK shuts down.
type Picker interface {
	Pick(context.Context) (metadata.Instance, error)
	Close() error
}

// OpenPicker opens a shared picker for one service. Its context belongs to
// the provider, so an individual caller can time out without stopping setup.
type OpenPicker func(ctx context.Context, service string, maxStale time.Duration) (Picker, error)

// RegisterDiscovery registers a Boot adapter that can resolve @Client names.
// Call it from the adapter's init. Configure must only validate settings.
// The source is used between Start and Close, after all adapters have started.
// Its subscriptions are closed before the adapter releases its connection.
func RegisterDiscovery(name string, configure func(boot.Config) (discovery.Discovery, boot.Component, error)) {
	RegisterPicker(name, func(cfg boot.Config) (OpenPicker, boot.Component, error) {
		source, component, err := configure(cfg)
		if err != nil || source == nil {
			return nil, component, err
		}
		return fromDiscovery(source), component, nil
	})
}

func fromDiscovery(source discovery.Discovery) OpenPicker {
	return func(ctx context.Context, name string, maxStale time.Duration) (Picker, error) {
		return loadbalance.New(ctx, source, name, maxStale)
	}
}

// RegisterPicker registers an SDK that owns instance caching and selection.
// Use this instead of RegisterDiscovery for the same component.
func RegisterPicker(name string, configure func(boot.Config) (OpenPicker, boot.Component, error)) {
	p := &provider{name: name}
	boot.Register(name, func(cfg boot.Config) (boot.Component, error) {
		open, component, err := configure(cfg)
		if err != nil {
			return boot.Component{}, err
		}
		if open == nil {
			return boot.Component{}, errors.New("cloud: missing discovery provider")
		}
		start, closeSource := component.Start, component.Close
		component.Start = func(ctx context.Context) error {
			if start != nil {
				if err := start(ctx); err != nil {
					return err
				}
			}
			p.start(open)
			return nil
		}
		component.Close = func(ctx context.Context) error {
			return p.shutdown(ctx, closeSource)
		}
		return component, nil
	})
	providers = append(providers, p)
}

// Written only during adapter initialization, before Boot loads configuration.
var providers []*provider

type provider struct {
	name     string
	mu       sync.Mutex
	open     OpenPicker
	ctx      context.Context
	cancel   context.CancelFunc
	services map[string]*subscription
}

type subscription struct {
	ready  chan struct{}
	picker Picker
	err    error
}

func (p *provider) start(open OpenPicker) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.open = open
	p.services = make(map[string]*subscription)
}

// Open once per service, independently of the first caller's cancellation.
// A failed initial subscription can be retried on a subsequent request.
func (p *provider) picker(ctx context.Context, name string, maxStale time.Duration) (Picker, error) {
	p.mu.Lock()
	if p.services == nil {
		p.mu.Unlock()
		return nil, loadbalance.ErrClosed
	}
	s := p.services[name]
	if s == nil {
		s = &subscription{ready: make(chan struct{})}
		p.services[name] = s
		go p.subscribe(p.ctx, p.open, name, maxStale, s)
	}
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.ready:
		return s.picker, s.err
	}
}

func (p *provider) subscribe(ctx context.Context, open OpenPicker, name string, maxStale time.Duration, s *subscription) {
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			s.err = errors.New("cloud: discovery provider panicked opening a picker")
		}
		if s.err != nil {
			p.mu.Lock()
			if p.services[name] == s {
				delete(p.services, name)
			}
			p.mu.Unlock()
		}
		close(s.ready)
	}()
	s.picker, s.err = open(ctx, name, maxStale)
	if s.err == nil && s.picker == nil {
		s.err = errors.New("cloud: discovery provider returned no picker")
	}
	completed = true
}

// An opener can be inside a synchronous SDK call. The owner must outlive
// the final picker, even when the caller's shutdown budget expires.
func (p *provider) shutdown(ctx context.Context, closeSource func(context.Context) error) error {
	done := make(chan error, 1)
	go func() {
		err := p.close()
		if closeSource != nil {
			err = errors.Join(err, closeDiscovery(func() error { return closeSource(ctx) }))
		}
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Cleanup runs outside Boot's panic boundary. Isolate each adapter so a
// single failure cannot skip the remaining pickers or the source.
func closeDiscovery(fn func() error) (err error) {
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			err = errors.New("cloud: discovery cleanup panicked")
		}
	}()
	err = fn()
	completed = true
	return err
}

func (p *provider) close() error {
	p.mu.Lock()
	services := p.services
	p.services = nil
	p.open = nil
	if p.cancel != nil {
		p.cancel()
	}
	p.mu.Unlock()
	var err error
	for _, s := range services {
		<-s.ready
		if s.err == nil {
			err = errors.Join(err, closeDiscovery(s.picker.Close))
		}
	}
	return err
}
