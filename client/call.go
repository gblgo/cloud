// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package client

import (
	"bytes"
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/gblgo/cloud/loadbalance"
	"github.com/gblgo/cloud/metadata"
	"github.com/gblgo/gbl/boot"
	"github.com/gblgo/gbl/requestscope"
)

// Call is the wire description emitted for one annotated method. Path holds
// unescaped segments. Application code calls the annotated interface directly.
type Call struct {
	Service string      // Logical service name used for discovery.
	Method  string      // Uppercase HTTP verb.
	Route   string      // Compiled template, never a concrete URL.
	Path    []string    // Unescaped path segments without the leading slash.
	Query   url.Values  // Query values, including repeated keys.
	Header  http.Header // Explicit headers copied for each attempt.
	Body    any         // JSON value encoded as a whole. Use @BodyKey for an envelope.
	// Incoming overrides the current read-only snapshot when non-nil.
	// Only headers explicitly set on the outgoing request are sent.
	Incoming http.Header
	Before   []func(http.Header, *Request) error // Ordered hooks run on a fresh request before each send.
}

// Request is the outgoing HTTP request passed to @BeforeRequest functions.
// Service identifies the logical service even after instance selection.
// Read the shared inbound http.Header and change only this request's Header.
// The client closes the final request body even if a hook cancels dispatch.
// A hook replacing a body is responsible for releasing the previous one.
type Request struct {
	*http.Request
	Service string // Logical name before instance selection.
}

// StatusError describes a non-2xx response without exposing its payload.
type StatusError struct {
	Service    string // Logical service that returned the response.
	StatusCode int    // HTTP status outside the 2xx range.
}

// Error reports the service and status without exposing the response body.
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
	completed := false
	if x != nil {
		ctx = x.Context
		defer func() {
			if !completed {
				x.Panicked = true
			}
			x.Err = err
			x.End()
		}()
		if x.Blocked {
			completed = true
			return fmt.Errorf("%w: %s", ErrCircuitOpen, c.Service)
		}
	}
	err = c.send(ctx, runtime, x, dst)
	completed = true
	return err
}

func (c Call) send(ctx context.Context, runtime *runtimeClient, x *boot.HTTP, dst any) error {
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
	item, err := pickEndpoint(ctx, picker)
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
	dispatched := false
	if len(c.Before) > 0 {
		incoming := c.Incoming
		if incoming == nil {
			incoming = requestscope.Current()
		}
		out := &Request{Request: req, Service: c.Service}
		// Until Do takes ownership, a hook can supply a streaming body
		// and then fail, panic or exhaust the caller's deadline.
		defer func() {
			if !dispatched && out.Request != nil && out.Body != nil {
				_ = out.Body.Close()
			}
		}()
		for _, before := range c.Before {
			if err := before(incoming, out); err != nil {
				return false, fmt.Errorf("cloud: before request for %q: %w", c.Service, err)
			}
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if out.Request == nil {
				return false, fmt.Errorf("cloud: missing outgoing request for %q", c.Service)
			}
		}
		req = out.Request
		// A hook can replace the request. Preserve its context values and
		// cancellation without losing the caller's overall retry budget.
		if req.Context().Done() != ctx.Done() {
			sendCtx, cancel := context.WithCancelCause(req.Context())
			stop := context.AfterFunc(ctx, func() { cancel(context.Cause(ctx)) })
			defer func() { stop(); cancel(nil) }()
			req = req.WithContext(sendCtx)
		}
	}

	if x != nil && len(x.Header) > 0 {
		if req.Header == nil {
			req.Header = make(http.Header)
		}
		for k, v := range x.Header {
			req.Header[k] = slices.Clone(v)
		}
	}
	// Discovery, encoding and hooks may exhaust the budget before dispatch.
	// Such calls must not consume a half-open probe as a downstream failure.
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := req.Context().Err(); err != nil {
		return false, err
	}
	safe := req.Method == c.Method && c.Body == nil && (req.Body == nil || req.Body == http.NoBody) &&
		(req.Method == http.MethodGet || req.Method == http.MethodHead || req.Method == http.MethodOptions)
	if x != nil {
		x.Attempts++
		x.Status = 0
		x.Bytes = 0
	}
	dispatched = true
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

// Restrict the optimization to the built-in balancer. A wrapper embedding
// Balancer may override Pick while inheriting PickEndpoint unchanged.
func pickEndpoint(ctx context.Context, p Picker) (metadata.Instance, error) {
	if _, builtin := p.(*loadbalance.Balancer); !builtin {
		return p.Pick(ctx)
	}
	// Keep compiling against older cloud modules without PickEndpoint.
	if lean, ok := p.(interface {
		PickEndpoint(context.Context) (metadata.Instance, error)
	}); ok {
		return lean.PickEndpoint(ctx)
	}
	return p.Pick(ctx)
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

// Inspect the entire pointer chain before allocating. User-defined
// decoders and invalid destinations must fall back to json.Unmarshal.
func assignRaw(dst any, data []byte) bool {
	v := reflect.ValueOf(dst)
	if !v.IsValid() || v.Kind() != reflect.Pointer || v.IsNil() {
		return false
	}
	t := v.Type()
	for depth := 0; t.Kind() == reflect.Pointer; depth++ {
		if depth >= 64 || t.Implements(reflect.TypeFor[json.Unmarshaler]()) || t.Implements(reflect.TypeFor[encoding.TextUnmarshaler]()) {
			return false
		}
		t = t.Elem()
	}
	if t.Kind() != reflect.String && (t.Kind() != reflect.Slice || t.Elem().Kind() != reflect.Uint8) {
		return false
	}
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		v = v.Elem()
	}
	if t.Kind() == reflect.String {
		v.SetString(string(data))
	} else {
		v.SetBytes(data)
	}
	return true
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
	if dst == (*[]byte)(nil) || dst == (*string)(nil) {
		return fmt.Errorf("cloud: nil response destination for %q", service)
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
	// GBL writes defined strings and byte slices as their underlying wire
	// types. Keep JSON and user-defined decoding authoritative.
	media, _, _ := strings.Cut(res.Header.Get("Content-Type"), ";")
	media = strings.ToLower(strings.TrimSpace(media))
	// A missing media type historically used JSON for defined types.
	// Preserve that convention when the body is valid JSON.
	if media != "application/json" && !strings.HasSuffix(media, "+json") &&
		(media != "" || !json.Valid(data)) && assignRaw(dst, data) {
		return nil
	}
	if err := json.Unmarshal(data, dst); err != nil {
		return fmt.Errorf("cloud: decode response from %q: %w", service, err)
	}
	return nil
}
