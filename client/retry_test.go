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
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gblgo/cloud/metadata"
)

func TestHTTPRetryPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, method string
		status       int
		retryAfter   bool
		want         int
	}{
		{"transient", "GET", 503, false, 2},
		{"retryAfter", "GET", 503, true, 1},
		{"post", "POST", 502, false, 1},
		{"redirect", "GET", 302, false, 1},
		{"decode", "GET", 200, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, hooks atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if r.Header.Get("X-Try") != strconv.Itoa(int(n)) || r.URL.Path != "/orders/one two" || r.URL.Query().Get("limit") != "1" {
					t.Errorf("request %d: %s", n, r.URL)
				}
				if n == 1 {
					if tc.retryAfter {
						w.Header().Set("Retry-After", "1")
					}
					if tc.status == 302 {
						w.Header().Set("Location", "/unexpected")
					}
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte("not json"))
					return
				}
				_, _ = w.Write([]byte("42"))
			}))
			defer srv.Close()
			addr := srv.Listener.Addr().(*net.TCPAddr)
			c, err := configuredComponent(3*time.Second, []metadata.Instance{{Name: "orders", Address: addr.IP.String(), Port: addr.Port}}, nil, 0, retryPolicy{MaxAttempts: 3})
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			defer c.Close(t.Context())
			call := Call{Service: "orders", Method: tc.method, Path: []string{"orders", "one two"}, Query: map[string][]string{"limit": {"1"}}, Before: []func(http.Header, *Request) error{
				func(_ http.Header, r *Request) error {
					if r.Header.Get("X-Try") != "" {
						t.Error("leaked hook state")
					}
					r.Header.Set("X-Try", strconv.Itoa(int(hooks.Add(1))))
					return nil
				},
			}}
			var out int
			err = call.Do(t.Context(), &out)
			if int(calls.Load()) != tc.want || calls.Load() != hooks.Load() {
				t.Fatalf("calls=%d hooks=%d", calls.Load(), hooks.Load())
			}
			if tc.want == 2 {
				if err != nil || out != 42 {
					t.Fatal(out, err)
				}
			} else if tc.status == 200 {
				if err == nil {
					t.Error("accepted undecodable response")
				}
			} else {
				var status *StatusError
				if !errors.As(err, &status) || status.StatusCode != tc.status {
					t.Fatalf("status: %v", err)
				}
			}
		})
	}
}

func TestClientStartupIsolation(t *testing.T) {
	instance := []metadata.Instance{{Name: "orders", Address: "localhost", Port: 80}}
	for _, bad := range []retryPolicy{{MaxAttempts: 0}, {MaxAttempts: 6}, {MaxAttempts: 1, Backoff: -time.Second}} {
		if _, err := configuredComponent(time.Second, instance, nil, 0, bad); err == nil {
			t.Error("invalid retry policy", bad)
		}
	}
	a, err := newComponent(time.Second, instance, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	b, err := newComponent(time.Second, instance, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer a.Close(t.Context())
	first := active.Load()
	if err := b.Start(t.Context()); err == nil {
		t.Error("accepted duplicate start")
	}
	if err := b.Close(t.Context()); err != nil || active.Load() != first {
		t.Fatal("lost original client", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := (Call{Service: "orders"}).Do(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
