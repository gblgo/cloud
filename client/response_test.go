// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package client

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestNamedText(t *testing.T) {
	type State string
	var state State
	r := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/plain; charset=utf-8"}}, Body: io.NopCloser(strings.NewReader("ready"))}
	if err := readResponse("svc", r, &state); err != nil || state != "ready" {
		t.Fatalf("state=%q err=%v", state, err)
	}
}

type customText string

func (s *customText) UnmarshalJSON(data []byte) error {
	*s = customText("decoded:" + string(data))
	return nil
}

func TestNamedJSONResponses(t *testing.T) {
	type State string
	read := func(media string, dst any) {
		t.Helper()
		r := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {media}}, Body: io.NopCloser(strings.NewReader(`"ready"`))}
		if err := readResponse("svc", r, dst); err != nil {
			t.Fatal(err)
		}
	}
	for _, media := range []string{"application/json", "application/vnd.test+json", ""} {
		var state State
		read(media, &state)
		if state != "ready" {
			t.Fatal(media, state)
		}
	}
	var raw json.RawMessage
	read("application/json", &raw)
	if string(raw) != `"ready"` {
		t.Fatal(string(raw))
	}
	var custom customText
	read("text/plain", &custom)
	if custom != `decoded:"ready"` {
		t.Fatal(custom)
	}
}

func TestNamedRawResponses(t *testing.T) {
	type Blob []byte
	var b *Blob
	if !assignRaw(&b, []byte("ok")) || string(*b) != "ok" {
		t.Fatal(b)
	}
	var text *string
	if !assignRaw(&text, []byte("ok")) || *text != "ok" {
		t.Fatal(text)
	}
}
