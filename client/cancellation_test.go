// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package client

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gblgo/cloud/metadata"
)

func TestCancellationAndNoReplay(t *testing.T) {
	entered := make(chan struct{})
	stopped := make(chan struct{})
	var writes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			writes.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			// A committed side effect followed by a lost response must not
			// replay a POST, even when multiple targets are available.
			panic(http.ErrAbortHandler)
		}
		close(entered)
		select {
		case <-r.Context().Done():
			close(stopped)
		case <-time.After(4 * time.Second):
			t.Error("request not canceled")
		}
	}))
	defer server.Close()
	addr := server.Listener.Addr().(*net.TCPAddr)
	item := metadata.Instance{Name: "orders", Address: addr.IP.String(), Port: addr.Port}
	c, err := newComponent(6*time.Second, []metadata.Instance{item, item}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer c.Close(t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- (Call{Service: "orders", Method: "GET"}).Do(ctx, nil) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("downstream did not receive request")
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation not propagated")
	}
	err = (Call{Service: "orders", Method: "POST", Body: map[string]int{"count": 1}}).Do(t.Context(), nil)
	if err == nil || writes.Load() != 1 {
		t.Fatalf("POST error=%v, writes=%d", err, writes.Load())
	}
}
