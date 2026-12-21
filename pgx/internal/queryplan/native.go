// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

package queryplan

import (
	"regexp"
	"time"
)

var canonicalUUID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// PostgresNative reports the PostgreSQL type x can be compared with vs in, keeping its index, when
// x is a uuid or date column and every member of vs is a constant spelling that type canonically,
// so the answer is the text comparison's.
func PostgresNative(x Expr, vs []Expr) (Column, []any, string, bool) {
	col, ok := x.(Column)
	if !ok || len(vs) == 0 {
		return Column{}, nil, "", false
	}
	constants := make([]any, len(vs))
	for i, v := range vs {
		lit, ok := v.(Lit)
		if !ok {
			return Column{}, nil, "", false
		}
		s, ok := lit.V.(string)
		if !ok || !spellsNatively(col.Type, s) {
			return Column{}, nil, "", false
		}
		constants[i] = s
	}
	switch col.Type {
	case ValueUUID:
		return col, constants, "uuid", true
	default:
		return col, constants, "date", true
	}
}

func spellsNatively(t ValueType, s string) bool {
	switch t {
	case ValueUUID:
		return canonicalUUID.MatchString(s)
	case ValueDate:
		d, err := time.Parse(time.DateOnly, s)
		return err == nil && d.Format(time.DateOnly) == s && d.Year() >= 1
	default:
		return false
	}
}

// PostgresNativeEquality is PostgresNative for l = r, with the constant on either side.
func PostgresNativeEquality(l, r Expr) (Column, []any, string, bool) {
	if _, ok := l.(Lit); ok {
		l, r = r, l
	}
	return PostgresNative(l, []Expr{r})
}
