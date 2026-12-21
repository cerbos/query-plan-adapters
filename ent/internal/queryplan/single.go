// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

package queryplan

import (
	"errors"
	"strconv"
)

// errSingleComparison refuses a comparison of a ValueFloat column with a number it does not hold
// exactly. The store widens the column to a double, 0.1f to 0.10000000149011612, where the
// application sends the shortest decimal that reads back as it, 0.1.
var errSingleComparison = errors.New(
	"a single-precision column compares exactly only with a constant a float holds exactly and writes as itself, or " +
		"another single-precision column: the store widens 0.1f to 0.10000000149011612, where " +
		"the application sends 0.1",
)

var errSingleArithmetic = errors.New(
	"arithmetic or a conversion over a single-precision column reads the widened double, not " +
		"the decimal the application sends",
)

// holdsSingle reports whether v reads a ValueFloat column, directly, through a to-one hop or in
// a ternary arm.
func holdsSingle(v value) bool {
	switch t := v.(type) {
	case Case:
		for _, w := range t.Whens {
			if holdsSingle(w.Then) {
				return true
			}
		}
		return t.Else != nil && holdsSingle(t.Else)
	case positionalElement:
		return holdsSingle(t.element)
	}
	c, ok := scalarColumn(v)
	return ok && c.Type == ValueFloat
}

// singleComparable reports whether other compares exactly with a single-precision column.
func singleComparable(other value) bool {
	if other == nil || holdsSingle(other) {
		return true
	}
	if f, ok := other.(float64); ok {
		if float64(float32(f)) != f {
			return false
		}
		shortest, err := strconv.ParseFloat(strconv.FormatFloat(f, 'g', -1, 32), 64)
		return err == nil && shortest == f
	}
	kind := scalarKind(other)
	return kind != "" && kind != "number"
}

func checkSingleComparison(l, r value) error {
	if holdsSingle(l) && !singleComparable(r) || holdsSingle(r) && !singleComparable(l) {
		return errSingleComparison
	}
	return nil
}

func checkSingleMembership(x value, members []any) error {
	if !holdsSingle(x) {
		return nil
	}
	for _, m := range members {
		if !singleComparable(m) {
			return errSingleComparison
		}
	}
	return nil
}
