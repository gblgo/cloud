// Copyright 2026-present lutme. All rights reserved.
// Use of this source code is governed by a MIT style
// license that can be found in the LICENSE file.

// Package service keeps service name validation consistent across Cloud.
package service

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ValidateName checks a logical service name without changing its spelling.
func ValidateName(name string) error {
	if name == "" || !utf8.ValidString(name) {
		return errors.New("cloud: service name must be a nonempty UTF-8 string")
	}
	if strings.IndexFunc(name, unicode.IsSpace) >= 0 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return errors.New("cloud: service name contains whitespace or control characters")
	}
	return nil
}
