// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gblgo/cloud/loadbalance"
	"github.com/gblgo/cloud/metadata"
	"github.com/gblgo/gbl/boot"
)

type wrappedPicker struct {
	*loadbalance.Balancer
	err error
}

func (p wrappedPicker) Pick(context.Context) (metadata.Instance, error) {
	return metadata.Instance{}, p.err
}

type unexpectedSend struct{ sent bool }

func (t *unexpectedSend) RoundTrip(*http.Request) (*http.Response, error) {
	t.sent = true
	return nil, errors.New("unexpected HTTP dispatch")
}

func TestCancelBeforeDispatchDoesNotCountAttempt(t *testing.T) {
	c, err := newComponent(time.Second, []metadata.Instance{{Name: "users", Address: "127.0.0.1", Port: 1}}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer c.Close(t.Context())
	runtime := active.Load()
	tr := new(unexpectedSend)
	runtime.http.Transport = tr
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	call := Call{Service: "users", Method: "GET", Path: []string{"info"}, Before: []func(http.Header, *Request) error{
		func(_ http.Header, req *Request) error {
			cancel()
			req.Request = req.WithContext(context.Background())
			return nil
		},
	}}
	x := &boot.HTTP{Client: true}
	_, err = call.attempt(ctx, runtime, x, nil)
	if !errors.Is(err, context.Canceled) || tr.sent || x.Attempts != 0 {
		t.Fatalf("err=%v, sent=%t, attempts=%d", err, tr.sent, x.Attempts)
	}
}

type waitForCancel struct{ cancel context.CancelFunc }

func (tr waitForCancel) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.cancel()
	select {
	case <-req.Context().Done():
		return nil, req.Context().Err()
	case <-time.After(time.Second):
		return nil, errors.New("replacement request lost caller cancellation")
	}
}

func TestReplacedRequestStillObservesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c, err := newComponent(3*time.Second, []metadata.Instance{{Name: "users", Address: "127.0.0.1", Port: 1}}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer c.Close(t.Context())
	active.Load().http.Transport = waitForCancel{cancel}
	call := Call{Service: "users", Method: "GET", Path: []string{"info"}, Before: []func(http.Header, *Request) error{
		func(_ http.Header, req *Request) error {
			req.Request = req.WithContext(context.Background())
			return nil
		},
	}}
	if err := call.Do(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestEmbeddedPickerKeepsOverride(t *testing.T) {
	want := errors.New("custom policy")
	p := wrappedPicker{Balancer: new(loadbalance.Balancer), err: want}
	if _, err := pickEndpoint(t.Context(), p); !errors.Is(err, want) {
		t.Fatal("custom Pick bypassed", err)
	}
}

func TestTypedNilResponseDestination(t *testing.T) {
	for _, dst := range []any{(*string)(nil), (*[]byte)(nil)} {
		r := &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}
		if err := readResponse("users", r, dst); err == nil {
			t.Errorf("accepted %T", dst)
		}
	}
}
