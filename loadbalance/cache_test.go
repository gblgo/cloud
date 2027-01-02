// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package loadbalance

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gblgo/cloud/discovery"
	"github.com/gblgo/cloud/metadata"
)

type watchSource struct {
	discovery.Discovery
	watch func() discovery.Watcher
}

func (s watchSource) Watch(context.Context, string) (discovery.Watcher, error) { return s.watch(), nil }

type faultyStream struct {
	port          int
	calls, closed int
}

func (w *faultyStream) Next(ctx context.Context) ([]metadata.Instance, error) {
	w.calls++
	if w.port == 0 || (w.port == 1 && w.calls > 1) {
		panic("SDK lost connection")
	}
	if w.calls == 1 {
		return []metadata.Instance{{Name: "svc", Address: "localhost", Port: w.port}}, nil
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (w *faultyStream) Close() error {
	w.closed++
	if w.port != 1 {
		panic("SDK close")
	}
	return nil
}

func TestInitialWatcherFailureReleasesSubscription(t *testing.T) {
	w := new(faultyStream)
	b, err := New(t.Context(), watchSource{watch: func() discovery.Watcher { return w }}, "svc", 0)
	if err == nil || b != nil || w.closed != 1 {
		t.Fatalf("balancer=%v err=%v closed=%d", b, err, w.closed)
	}
}

func TestReconnectAfterWatcherPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := &faultyStream{port: 1}, &faultyStream{port: 2}
		opens := 0
		source := watchSource{watch: func() discovery.Watcher {
			opens++
			switch opens {
			case 1:
				return first
			case 2:
				panic("reconnect")
			default:
				return last
			}
		}}
		b, err := New(t.Context(), source, "svc", 0)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		synctest.Wait()
		if n, err := b.Status(); err == nil || n != 0 || first.closed != 1 {
			t.Fatalf("stale routing after panic: %d %v closed=%d", n, err, first.closed)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		v, err := b.Pick(t.Context())
		if err != nil || v.Port != 2 {
			t.Fatalf("reconnect: %+v %v", v, err)
		}
		closeErr := b.Close()
		if closeErr == nil || !errors.Is(b.Close(), closeErr) || last.closed != 1 {
			t.Fatalf("close result=%v count=%d", closeErr, last.closed)
		}
	})
}
