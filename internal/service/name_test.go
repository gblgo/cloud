// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

package service

import "testing"

func TestServiceName(t *testing.T) {
	for _, name := range []string{"", "bad name", "a\tb", "a\u3000b", "a\x00b", "\xff"} {
		if ValidateName(name) == nil {
			t.Errorf("accepted %q", name)
		}
	}
	for _, name := range []string{"items-v2", "库存.查询"} {
		if err := ValidateName(name); err != nil {
			t.Error(err)
		}
	}
}
