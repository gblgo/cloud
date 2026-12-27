// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package client

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gblgo/cloud/discovery"
	"github.com/gblgo/cloud/loadbalance"
	"github.com/gblgo/cloud/metadata"
)

type testSource struct {
	discovery.Discovery
	count atomic.Int32
	gate  chan struct{}
	fail  atomic.Bool
}

func (s *testSource) Watch(ctx context.Context, name string) (discovery.Watcher, error) {
	s.count.Add(1)
	if s.fail.Swap(false) {
		return nil, errors.New("unavailable")
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.gate:
		return s.Discovery.Watch(ctx, name)
	}
}

func TestSharedSubscription(t *testing.T) {
	static, _ := discovery.NewStatic()
	src := &testSource{Discovery: static, gate: make(chan struct{})}
	p := &provider{}
	p.start(fromDiscovery(src))
	defer p.close()
	src.fail.Store(true)
	if _, err := p.picker(t.Context(), "users", 0); err == nil {
		t.Fatal("initial failure hidden")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
	defer cancel()
	if _, err := p.picker(ctx, "users", 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	var group sync.WaitGroup
	var first atomic.Pointer[loadbalance.Balancer]
	for range 32 {
		group.Go(func() {
			b, err := p.picker(t.Context(), "users", 0)
			if err != nil {
				t.Error(err)
				return
			}
			first.CompareAndSwap(nil, b.(*loadbalance.Balancer))
			if b != first.Load() {
				t.Error("duplicate balancer")
			}
		})
	}
	close(src.gate)
	group.Wait()
	if src.count.Load() != 2 {
		t.Fatal("expected one retry shared by all callers")
	}
	if err := p.close(); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Load().Pick(t.Context()); !errors.Is(err, loadbalance.ErrClosed) {
		t.Fatal(err)
	}
	if _, err := p.picker(t.Context(), "users", 0); !errors.Is(err, loadbalance.ErrClosed) {
		t.Fatal(err)
	}
}

func TestDynamicWithStaticOverrides(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer server.Close()
	addr := server.Listener.Addr().(*net.TCPAddr)
	item := metadata.Instance{Name: "user-service", Address: addr.IP.String(), Port: addr.Port}
	static, err := discovery.NewStatic(item)
	if err != nil {
		t.Fatal(err)
	}
	src := &testSource{Discovery: static, gate: make(chan struct{})}
	close(src.gate)
	p := &provider{}
	p.start(fromDiscovery(src))
	defer p.close()
	item.Name = "local"
	c, err := newComponent(time.Second, []metadata.Instance{item}, p, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer c.Close(t.Context())
	for _, name := range []string{"local", "user-service", "user-service"} {
		if err := (Call{Service: name, Method: "GET"}).Do(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
	}
	if src.count.Load() != 1 {
		t.Fatal("static targets should never use discovery")
	}
}

func TestShutdownDuringSubscription(t *testing.T) {
	static, _ := discovery.NewStatic()
	src := &testSource{Discovery: static, gate: make(chan struct{})}
	p := &provider{}
	p.start(fromDiscovery(src))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := p.picker(ctx, "users", 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if err := p.close(); err != nil {
		t.Fatal(err)
	}
}

type sequencePicker struct {
	nodes  []metadata.Instance
	picks  atomic.Int32
	closes atomic.Int32
}

func (s *sequencePicker) Pick(context.Context) (metadata.Instance, error) {
	index := int(s.picks.Add(1)) - 1
	if index >= len(s.nodes) {
		return metadata.Instance{}, errors.New("unexpected extra attempt")
	}
	return s.nodes[index], nil
}

func (s *sequencePicker) Close() error {
	s.closes.Add(1)
	return nil
}

func TestRetryReselectsWithNativePicker(t *testing.T) {
	ctx := t.Context()
	s := &sequencePicker{}
	for _, status := range []int{503, 204} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
		}))
		defer srv.Close()
		addr := srv.Listener.Addr().(*net.TCPAddr)
		s.nodes = append(s.nodes, metadata.Instance{Name: "users", Address: addr.IP.String(), Port: addr.Port})
	}
	var opens atomic.Int32
	p := &provider{}
	p.start(func(_ context.Context, name string, stale time.Duration) (Picker, error) {
		if name != "users" || stale != time.Minute {
			return nil, errors.New("unexpected service or stale limit")
		}
		opens.Add(1)
		return s, nil
	})
	defer p.close()
	c, err := configuredComponent(2*time.Second, nil, p, time.Minute, retryPolicy{MaxAttempts: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	if err = (Call{Method: "GET", Service: "users"}).Do(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err = p.close(); err != nil {
		t.Fatal(err)
	}
	if opens.Load() != 1 || s.picks.Load() != 2 || s.closes.Load() != 1 {
		t.Fatalf("open=%d picks=%d close=%d", opens.Load(), s.picks.Load(), s.closes.Load())
	}
}
