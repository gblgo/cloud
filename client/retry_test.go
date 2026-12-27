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
	"sync/atomic"
	"testing"
	"time"

	"github.com/gblgo/cloud/metadata"
)

func TestRetryBudget(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.URL.Path == "/recover" && n == 2 {
			w.WriteHeader(204)
			return
		}
		if r.URL.Path == "/later" {
			w.Header().Set("Retry-After", "30")
		}
		if r.URL.Path == "/bad" {
			w.WriteHeader(422)
			return
		}
		w.WriteHeader(503)
	}))
	defer srv.Close()
	addr := srv.Listener.Addr().(*net.TCPAddr)
	nodes := []metadata.Instance{{Name: "peer", Address: addr.IP.String(), Port: addr.Port}}
	for _, tc := range []struct {
		path, method string
		want         int32
		budget       time.Duration
	}{
		{"recover", "GET", 2, time.Second}, {"fail", "GET", 3, time.Second}, {"fail", "POST", 1, time.Second},
		{"bad", "GET", 1, time.Second}, {"later", "GET", 1, time.Second}, {"deadline", "GET", 1, 150 * time.Millisecond},
	} {
		calls.Store(0)
		policy := retryPolicy{MaxAttempts: 3, Backoff: time.Millisecond}
		if tc.path == "deadline" {
			policy.Backoff = time.Second
		}
		c, err := configuredComponent(tc.budget, nodes, nil, 0, policy)
		if err != nil {
			t.Fatal(err)
		}
		if err = c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		err = (Call{Method: tc.method, Service: "peer", Path: []string{tc.path}}).Do(t.Context(), nil)
		c.Close(t.Context())
		if (err == nil) != (tc.path == "recover") || calls.Load() != tc.want || tc.path == "deadline" && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s %s: %v, attempts %d", tc.method, tc.path, err, calls.Load())
		}
	}
	for _, n := range []int{0, 6} {
		if _, err := configuredComponent(time.Second, nodes, nil, 0, retryPolicy{MaxAttempts: n}); err == nil {
			t.Error("invalid attempts accepted")
		}
	}
}
