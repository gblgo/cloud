// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package loadbalance

import (
	"fmt"

	"github.com/gblgo/cloud/metadata"
)

// A pool owns the eligible endpoints of a single snapshot. Only the cursor
// and scores change between updates.
type pool struct {
	items  []metadata.Instance
	cursor int
	scores []score
	total  float64
}

type score struct {
	weight  float64
	current float64
}

func weight(item metadata.Instance) float64 {
	if item.Weight == 0 {
		return 1
	}
	return item.Weight
}

func newPool(name string, snapshot []metadata.Instance) (pool, error) {
	// Watcher.Next transfers ownership. Filter in place once per update.
	p := pool{items: snapshot[:0]}
	var largest float64
	equal := true
	for i, item := range snapshot {
		if item.Name != name {
			return pool{}, fmt.Errorf("cloud: instance %d belongs to %q, expected %q", i, item.Name, name)
		}
		if err := item.Validate(); err != nil {
			return pool{}, fmt.Errorf("cloud: invalid instance %d for %q: %w", i, name, err)
		}
		if item.Unhealthy {
			continue
		}
		w := weight(item)
		if len(p.items) != 0 && w != largest {
			equal = false
		}
		largest = max(largest, w)
		p.items = append(p.items, item)
	}
	if len(p.items) == 0 {
		return pool{}, nil
	}
	clear(snapshot[len(p.items):])
	if equal {
		return p, nil
	}
	// Dividing by the maximum keeps the sum finite even for large weights.
	p.scores = make([]score, len(p.items))
	for i, item := range p.items {
		w := weight(item) / largest
		p.scores[i].weight = w
		p.total += w
	}
	return p, nil
}

func (p *pool) resume(old *pool) {
	if len(p.items) != len(old.items) {
		return
	}
	for i, item := range p.items {
		prev := old.items[i]
		if prev.Address != item.Address || prev.Port != item.Port || prev.Scheme != item.Scheme ||
			prev.Id != item.Id || weight(prev) != weight(item) {
			return
		}
	}
	p.cursor = old.cursor
	p.scores = old.scores
}

func (p *pool) next() metadata.Instance {
	if p.scores == nil {
		item := p.items[p.cursor]
		p.cursor++
		if p.cursor == len(p.items) {
			p.cursor = 0
		}
		return item
	}

	// Each endpoint accumulates its share. Charge the winner one full
	// round so a large weight does not produce a long burst of requests.
	best := 0
	p.scores[0].current += p.scores[0].weight
	high := p.scores[0].current
	for i := 1; i < len(p.scores); i++ {
		s := &p.scores[i]
		s.current += s.weight
		if s.current > high {
			best, high = i, s.current
		}
	}
	p.scores[best].current -= p.total
	return p.items[best]
}
