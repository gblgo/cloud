// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package discovery

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/gblgo/cloud/metadata"
)

func TestStaticSnapshotOwnership(t *testing.T) {
	item := metadata.Instance{Name: "users", Address: "localhost", Port: 9001, Metadata: map[string]string{"zone": "west"}}
	d, err := NewStatic(item)
	if err != nil {
		t.Fatal(err)
	}
	item.Metadata["zone"] = "east"
	data, err := d.GetInstances(t.Context(), "users")
	if err != nil || len(data) != 1 || data[0].Metadata["zone"] != "west" {
		t.Fatalf("input aliases snapshot: %v %v", data, err)
	}
	data[0].Metadata["zone"] = "north"
	w, err := d.Watch(t.Context(), "users")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := w.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled Next", err)
	}
	first, err := w.Next(t.Context())
	if err != nil || len(first) != 1 || first[0].Metadata["zone"] != "west" {
		t.Fatalf("snapshot lost: %v %v", first, err)
	}
	done := make(chan error, 1)
	go func() { _, err := w.Next(t.Context()); done <- err }()
	for attempt := 1; attempt <= 2; attempt++ {
		if err := w.Close(); err != nil {
			t.Errorf("Close call %d: %v", attempt, err)
		}
	}
	if err := <-done; !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
}

func TestStaticEmptyService(t *testing.T) {
	d, err := NewStatic()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.GetInstances(t.Context(), "bad name"); err == nil {
		t.Error("invalid service name accepted")
	}
	w, err := d.Watch(t.Context(), "unregistered")
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	first, err := w.Next(t.Context())
	if err != nil || len(first) != 0 {
		t.Fatalf("empty service %v %v", first, err)
	}
}
