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
	"unicode"
)

// Call is the wire description emitted for one annotated method. Path holds
// unescaped segments. Application code calls the annotated interface directly.
type Call struct {
	Service string
	Method  string
	Path    []string
	Query   url.Values
	Header  http.Header
	Body    any
	// Incoming is a read-only snapshot shared by calls from one handler.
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

// Do selects an instance once and decodes a successful response into dst.
// A nil destination discards the response. Empty responses leave dst unchanged.
func (c Call) Do(ctx context.Context, dst any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	runtime := active.Load()
	if runtime == nil {
		return errors.New("cloud: client unavailable, check gbl.cloud.client.enabled and gbl.Run")
	}
	picker := runtime.services[c.Service]
	if picker == nil {
		return fmt.Errorf("cloud: no configuration for service %q", c.Service)
	}
	item, err := picker.Pick(ctx)
	if err != nil {
		return fmt.Errorf("cloud: select %q: %w", c.Service, err)
	}
	scheme := item.Scheme
	if scheme == "" {
		scheme = "http"
	}
	for _, part := range c.Path {
		if part == "" || part == "." || part == ".." || strings.ContainsAny(part, "/\\") || strings.IndexFunc(part, unicode.IsControl) >= 0 {
			return fmt.Errorf("cloud: invalid path segment for %q", c.Service)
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
			return fmt.Errorf("cloud: encode request for %q: %w", c.Service, err)
		}
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, c.Method, target.String(), body)
	if err != nil {
		return err
	}
	for key, values := range c.Header {
		req.Header[http.CanonicalHeaderKey(key)] = slices.Clone(values)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.GetBody = nil
	}
	if len(c.Before) > 0 {
		out := &Request{Request: req, Service: c.Service}
		for _, before := range c.Before {
			if err := before(c.Incoming, out); err != nil {
				return fmt.Errorf("cloud: before request for %q: %w", c.Service, err)
			}
			if out.Request == nil {
				return fmt.Errorf("cloud: missing outgoing request for %q", c.Service)
			}
		}
		req = out.Request
	}
	res, err := runtime.http.Do(req)
	if err != nil {
		return fmt.Errorf("cloud: %s %s: %w", c.Method, c.Service, err)
	}
	return readResponse(c.Service, res, dst)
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
