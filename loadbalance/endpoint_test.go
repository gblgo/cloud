// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package loadbalance

import (
	"context"
	"fmt"
	"testing"

	"github.com/gblgo/cloud/metadata"
)

func BenchmarkBalancerPick(b *testing.B) {
	for _, tc := range []struct {
		n              int
		weighted, meta bool
	}{{128, false, false}, {128, true, false}, {128, true, true}, {1024, true, false}} {
		b.Run(fmt.Sprintf("%d/weights=%v/map=%v", tc.n, tc.weighted, tc.meta), func(b *testing.B) {
			var items []metadata.Instance
			for i := range tc.n {
				v := metadata.Instance{Name: "svc", Address: "localhost", Port: 1000 + i, Weight: 1}
				if tc.weighted {
					v.Weight += float64(i % 3)
				}
				if tc.meta {
					v.Metadata = map[string]string{"zone": "abc"}
				}
				items = append(items, v)
			}
			p, err := newPool("svc", items)
			if err != nil {
				b.Fatal(err)
			}
			bal := &Balancer{pool: p, cancel: func() {}}
			ctx := context.Background()
			for b.Loop() {
				if _, err := bal.Pick(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestEndpointIsolation(t *testing.T) {
	items := []metadata.Instance{{Name: "svc", Address: "localhost", Port: 1001, Weight: 1, Metadata: map[string]string{"zone": "a"}}, {Name: "svc", Address: "localhost", Port: 1002, Weight: 3}}
	p, err := newPool("svc", items)
	if err != nil {
		t.Fatal(err)
	}
	b := &Balancer{pool: p, cancel: func() {}}
	count := 0
	for range 40 {
		v, err := b.PickEndpoint(context.Background())
		if err != nil || v.Metadata != nil {
			t.Fatal(v, err)
		}
		if v.Port == 1001 {
			count++
		}
	}
	if count != 10 {
		t.Fatal(count)
	}
	for range 8 {
		v, err := b.Pick(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if v.Port == 1001 {
			if v.Metadata["zone"] != "a" {
				t.Fatal("metadata leaked")
			}
			v.Metadata["zone"] = "changed"
		}
	}
}

func BenchmarkPickEndpoint(b *testing.B) {
	items := make([]metadata.Instance, 128)
	for i := range items {
		items[i] = metadata.Instance{Name: "svc", Address: "localhost", Port: 1000 + i, Weight: float64(1 + i%3), Metadata: map[string]string{"zone": "abc"}}
	}
	p, err := newPool("svc", items)
	if err != nil {
		b.Fatal(err)
	}
	bal := &Balancer{pool: p, cancel: func() {}}
	for b.Loop() {
		if _, err := bal.PickEndpoint(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}
