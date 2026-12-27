// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/gblgo/gbl/boot"

	"github.com/gblgo/gbl/requestscope"
)

// Call is the wire description emitted for one annotated method. Path holds
// unescaped segments. Application code calls the annotated interface directly.
type Call struct {
	Service string
	Method  string
	Route   string // Compiled template, never a concrete URL.
	Path    []string
	Query   url.Values
	Header  http.Header
	Body    any
	// Incoming overrides the current read-only snapshot when non-nil.
	// Only headers explicitly set on the outgoing request are sent.
	Incoming http.Header
	Before   []func(http.Header, *Request) error
}

// Request is the outgoing HTTP request passed to @BeforeRequest functions.
// Service identifies the logical service even after instance selection.
// Read the shared inbound http.Header and change only this request's Header.
type Request struct {
	*http.Request
	Service string
}

// StatusError describes a non-2xx response without exposing its payload.
type StatusError struct {
	Service    string
	StatusCode int
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("cloud: %s returned HTTP %d", e.Service, e.StatusCode)
}

// ErrCircuitOpen indicates a rejected call. No request was sent.
var ErrCircuitOpen = errors.New("cloud: circuit open")

// Do shares one deadline across discovery, all attempts and backoff.
// A nil destination discards the response. Empty responses leave dst unchanged.
func (c Call) Do(ctx context.Context, dst any) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	runtime := active.Load()
	if runtime == nil {
		return errors.New("cloud: client unavailable, check gbl.cloud.client.enabled and gbl.Run")
	}
	ctx, cancel := context.WithTimeout(ctx, runtime.http.Timeout)
	defer cancel()
	x := boot.BeginClient(ctx, c.Service, c.Method, c.Route, requestscope.TraceContext)
	if x != nil {
		ctx = x.Context
		defer func() {
			if v := recover(); v != nil {
				x.Panicked = true
				x.End()
				panic(v)
			}
			x.Err = err
			x.End()
		}()
		if x.Blocked {
			return fmt.Errorf("%w: %s", ErrCircuitOpen, c.Service)
		}
	}
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		retry, err := c.attempt(ctx, runtime, x, dst)
		if !retry || attempt >= runtime.retry.MaxAttempts {
			return err
		}
		timer := time.NewTimer(runtime.retry.Backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// Each attempt selects an instance and rebuilds the request so header changes
// from a previous run of the hooks cannot leak into the next attempt.
func (c Call) attempt(ctx context.Context, runtime *runtimeClient, x *boot.HTTP, dst any) (bool, error) {
	picker := runtime.services[c.Service]
	if picker == nil {
		if runtime.dynamic == nil {
			return false, fmt.Errorf("cloud: no configuration for service %q", c.Service)
		}
		var err error
		picker, err = runtime.dynamic.picker(ctx, c.Service, runtime.maxStale)
		if err != nil {
			return false, fmt.Errorf("cloud: discover %q: %w", c.Service, err)
		}
	}
	item, err := picker.Pick(ctx)
	if err != nil {
		return false, fmt.Errorf("cloud: select %q: %w", c.Service, err)
	}
	scheme := item.Scheme
	if scheme == "" {
		scheme = "http"
	}
	if scheme != "http" && scheme != "https" {
		return false, fmt.Errorf("cloud: unsupported scheme for service %q", c.Service)
	}
	for _, part := range c.Path {
		if part == "" || part == "." || part == ".." || strings.ContainsAny(part, "/\\") || strings.IndexFunc(part, unicode.IsControl) >= 0 {
			return false, fmt.Errorf("cloud: invalid path segment for %q", c.Service)
		}
	}
	target := url.URL{
		Scheme:   scheme,
		Host:     net.JoinHostPort(item.Address, strconv.Itoa(item.Port)),
		Path:     "/" + strings.Join(c.Path, "/"),
		RawQuery: c.Query.Encode(),
	}
	var body io.Reader
	if c.Body != nil {
		payload, err := json.Marshal(c.Body)
		if err != nil {
			return false, fmt.Errorf("cloud: encode request for %q: %w", c.Service, err)
		}
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, c.Method, target.String(), body)
	if err != nil {
		return false, err
	}
	for key, values := range c.Header {
		req.Header[http.CanonicalHeaderKey(key)] = slices.Clone(values)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.GetBody = nil
	}
	if len(c.Before) > 0 {
		incoming := c.Incoming
		if incoming == nil {
			incoming = requestscope.Current()
		}
		out := &Request{Request: req, Service: c.Service}
		for _, before := range c.Before {
			if err := before(incoming, out); err != nil {
				return false, fmt.Errorf("cloud: before request for %q: %w", c.Service, err)
			}
			if out.Request == nil {
				return false, fmt.Errorf("cloud: missing outgoing request for %q", c.Service)
			}
		}
		req = out.Request
	}

	if x != nil && len(x.Header) > 0 {
		if req.Header == nil {
			req.Header = make(http.Header)
		}
		for k, v := range x.Header {
			req.Header[k] = slices.Clone(v)
		}
	}
	safe := req.Method == c.Method && c.Body == nil && (req.Body == nil || req.Body == http.NoBody) &&
		(req.Method == http.MethodGet || req.Method == http.MethodHead || req.Method == http.MethodOptions)
	if x != nil {
		x.Attempts++
		x.Status = 0
		x.Bytes = 0
	}
	res, err := runtime.http.Do(req)
	if err != nil {
		var op *net.OpError
		transient := errors.As(err, &op) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
		return safe && transient && ctx.Err() == nil, fmt.Errorf("cloud: %s %s: %w", c.Method, c.Service, err)
	}
	if x != nil {
		x.Status = res.StatusCode
		res.Body = &countedBody{res.Body, x}
	}
	retry := safe && (res.StatusCode == 502 || res.StatusCode == 503 || res.StatusCode == 504) && res.Header.Get("Retry-After") == ""
	return retry, readResponse(c.Service, res, dst)
}

type countedBody struct {
	io.ReadCloser
	exchange *boot.HTTP
}

func (b *countedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.exchange.Bytes += n
	return n, err
}

const maxResponseBytes = 8 << 20

func readResponse(service string, res *http.Response, dst any) (err error) {
	defer func() {
		if closeErr := res.Body.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		// Drain small errors for connection reuse. Always preserve the status.
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 32<<10))
		return &StatusError{Service: service, StatusCode: res.StatusCode}
	}
	if dst == nil {
		_, err = io.Copy(io.Discard, io.LimitReader(res.Body, maxResponseBytes))
		return err
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxResponseBytes {
		return fmt.Errorf("cloud: response from %q exceeds 8 MiB", service)
	}
	if len(data) == 0 {
		return nil
	}
	switch out := dst.(type) {
	case *[]byte:
		*out = data
		return nil
	case *string:
		media, _, _ := strings.Cut(res.Header.Get("Content-Type"), ";")
		if !strings.EqualFold(strings.TrimSpace(media), "application/json") {
			*out = string(data)
			return nil
		}
	}
	if err := json.Unmarshal(data, dst); err != nil {
		return fmt.Errorf("cloud: decode response from %q: %w", service, err)
	}
	return nil
}
