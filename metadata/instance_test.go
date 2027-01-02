// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package metadata

import (
	"math"
	"strings"
	"testing"
)

func TestInstanceValidation(t *testing.T) {
	instance := Instance{Name: "svc", Port: 65535, Scheme: "http+unix", Weight: 0.5}
	for _, s := range []string{"::1", "127.0.0.1", "api.example.", "node-1", "192.168.1.1", "::ffff:127.0.0.1"} {
		instance.Address = s
		if err := instance.Validate(); err != nil {
			t.Errorf("%s: %v", s, err)
		}
	}
	for _, s := range []string{"", "0.0.0.0", "::", "fe80::1%eth0", "127.0.0.1:80", "a..b", "-host", "bad-", "node:80", "123.456", strings.Repeat("x", 64) + ".test"} {
		instance.Address = s
		if err := instance.Validate(); err == nil {
			t.Errorf("accepted %q", s)
		}
	}
	instance.Address = "localhost"
	for _, w := range []float64{math.NaN(), math.Inf(1), -1} {
		instance.Weight = w
		if err := instance.Validate(); err == nil {
			t.Error("accepted weight", w)
		}
	}
	instance.Weight = 0
	for _, scheme := range []string{"1http", "https:", "a b"} {
		instance.Scheme = scheme
		if err := instance.Validate(); err == nil {
			t.Error("accepted scheme", scheme)
		}
	}
	instance.Scheme = ""
	for _, port := range []int{0, 65536} {
		instance.Port = port
		if err := instance.Validate(); err == nil {
			t.Error("accepted port", port)
		}
	}
	instance.Metadata = map[string]string{"v": "1"}
	copy := instance.Clone()
	copy.Metadata["v"] = "2"
	if instance.Metadata["v"] != "1" {
		t.Fatal("metadata not copied")
	}
}
