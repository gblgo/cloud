// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package client

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/gblgo/cloud/metadata"
)

type trackedRequestBody struct{ closed int }

func (b *trackedRequestBody) Read([]byte) (int, error) { return 0, errors.New("unexpected read") }
func (b *trackedRequestBody) Close() error {
	b.closed++
	return nil
}

func TestAbortedHookReleasesBody(t *testing.T) {
	for _, fail := range []bool{false, true} {
		c, err := newComponent(time.Second, []metadata.Instance{{Name: "users", Address: "localhost", Port: 1}}, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err = c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		tr := new(unexpectedSend)
		active.Load().http.Transport = tr
		b := new(trackedRequestBody)
		ctx, cancel := context.WithCancel(t.Context())
		call := Call{Method: "POST", Service: "users", Before: []func(http.Header, *Request) error{func(_ http.Header, r *Request) error {
			r.Body = b
			if fail {
				return errors.New("abort")
			}
			cancel()
			return nil
		}}}
		err = call.Do(ctx, nil)
		cancel()
		if closeErr := c.Close(t.Context()); closeErr != nil {
			t.Fatal(closeErr)
		}
		if err == nil || tr.sent || b.closed != 1 {
			t.Errorf("fail=%v sent=%v close=%d err=%v", fail, tr.sent, b.closed, err)
		}
	}
}

func TestCanceledDiscoveryStartup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c, err := newComponent(time.Second, nil, new(provider), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(t.Context())
	if err = c.Start(ctx); !errors.Is(err, context.Canceled) || active.Load() != nil {
		t.Fatalf("published canceled client: %v", err)
	}
}
