// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package client

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gblgo/cloud/metadata"
	"github.com/gblgo/gbl/requestscope"
)

func TestBeforeRequestHeaders(t *testing.T) {
	received := make(chan http.Header, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header.Clone()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	addr := server.Listener.Addr().(*net.TCPAddr)
	component, err := newComponent(5*time.Second, []metadata.Instance{{Name: "users", Address: addr.IP.String(), Port: addr.Port}}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := component.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer component.Close(t.Context())
	stop := errors.New("stop before network")
	check := func(explicit http.Header, want string) {
		call := Call{Service: "users", Method: "GET", Path: []string{"users"}, Incoming: explicit}
		call.Before = []func(http.Header, *Request) error{
			func(in http.Header, out *Request) error {
				if got := in.Get("Id"); got != want {
					t.Errorf("got %q, want %q", got, want)
				}
				if out.Header.Get("Id") != "" {
					t.Error("inbound header was automatically sent")
				}
				out.Header.Set("Id", "outgoing")
				return nil
			},
			func(in http.Header, out *Request) error {
				if in.Get("Id") != want || out.Header.Get("Id") != "outgoing" {
					t.Error("hook headers not isolated")
				}
				return stop
			},
		}
		if err := call.Do(t.Context(), nil); !errors.Is(err, stop) {
			t.Fatalf("unexpected call result: %v", err)
		}
	}
	requestscope.Run(http.Header{"Id": {"inbound"}}, func() {
		check(nil, "inbound")
		check(http.Header{"Id": {"explicit"}}, "explicit")
		check(http.Header{}, "")
	})
	check(nil, "")

	// The originating scope has exited before the outgoing HTTP call begins.
	var task func()
	done := make(chan error, 1)
	requestscope.Run(http.Header{"X-Trace-Id": {"trace"}, "Cookie": {"private"}}, func() {
		task = requestscope.Wrap(func() {
			call := Call{Service: "users", Method: "GET", Path: []string{"users"}}
			call.Before = []func(http.Header, *Request) error{
				func(in http.Header, out *Request) error {
					out.Header.Set("X-Trace-Id", in.Get("X-Trace-Id"))
					return nil
				},
			}
			done <- call.Do(t.Context(), nil)
		})
	})
	go task()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if h := <-received; h.Get("X-Trace-Id") != "trace" || h.Get("Cookie") != "" {
		t.Errorf("unexpected outgoing headers: %v", h)
	}
}
