// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package client

import (
	"context"
	"errors"
	"testing"
	"time"
)

type cleanupPicker struct {
	Picker
	close func() error
}

func (p cleanupPicker) Close() error { return p.close() }

func TestProviderCleanupOrder(t *testing.T) {
	var p provider
	entered, release := make(chan struct{}), make(chan struct{})
	order := make(chan string, 2)
	p.start(func(context.Context, string, time.Duration) (Picker, error) {
		close(entered)
		<-release
		return cleanupPicker{close: func() error { order <- "picker"; return nil }}, nil
	})
	go p.picker(context.Background(), "blocked", time.Minute)
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := p.shutdown(ctx, func(context.Context) error { order <- "source"; return nil })
	close(release)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, want := range []string{"picker", "source"} {
		select {
		case got := <-order:
			if got != want {
				t.Fatalf("closed %s before %s", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("missing cleanup for %s", want)
		}
	}
}

func TestProviderPanics(t *testing.T) {
	var p provider
	ctx := context.Background()
	first := true
	p.start(func(context.Context, string, time.Duration) (Picker, error) {
		if first {
			first = false
			panic("open")
		}
		return cleanupPicker{close: func() error { panic("close") }}, nil
	})
	if _, err := p.picker(ctx, "svc", time.Minute); err == nil {
		t.Fatal("missing open error")
	}
	if _, err := p.picker(ctx, "svc", time.Minute); err != nil {
		t.Fatal(err)
	}
	sourceErr := errors.New("source cleanup failed")
	err := p.shutdown(ctx, func(context.Context) error { return sourceErr })
	if !errors.Is(err, sourceErr) || err.Error() == sourceErr.Error() {
		t.Fatal("expected both cleanup errors", err)
	}
}
