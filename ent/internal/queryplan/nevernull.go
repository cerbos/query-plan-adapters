// Copyright 2021-2027 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

package queryplan

import (
	"math"
	"slices"
)

// neverNullExpr reports whether a predicate is proven never to be SQL NULL: comparisons and IN
// over NOT NULL columns and non-null literals, IS [NOT] NULL, EXISTS, and AND / OR / NOT of those.
// A conjunct after `column IS NOT NULL` may read that column. Anything else proves nothing.
func neverNullExpr(e Expr, known []Column) bool {
	switch x := e.(type) {
	case BoolConst, IsNull:
		return true
	case Subquery:
		return x.Kind == SubqueryExists
	case Not:
		return neverNullExpr(x.X, known)
	case Cmp:
		return neverNullOperand(x.L, known) && neverNullOperand(x.R, known)
	case InList:
		return len(x.Vs) > 0 && neverNullOperand(x.X, known) &&
			!slices.ContainsFunc(x.Vs, func(v Expr) bool { return !neverNullOperand(v, known) })
	case Logic:
		for _, operand := range x.Xs {
			if !neverNullExpr(operand, known) {
				return false
			}
			if guard, ok := operand.(IsNull); ok && x.And && guard.Negate {
				if column, ok := guard.X.(Column); ok {
					known = append(known[:len(known):len(known)], column)
				}
			}
		}
		return len(x.Xs) > 0
	}
	return false
}

func neverNullOperand(e Expr, known []Column) bool {
	switch x := e.(type) {
	case Column:
		if x.NotNull {
			return true
		}
		for _, column := range known {
			if column.Qualifier == x.Qualifier && column.Name == x.Name {
				return true
			}
		}
	case Subquery:
		// COUNT(*) is zero over no rows, where a scalar projection is NULL.
		return x.Kind == SubqueryCount
	case Lit:
		switch v := x.V.(type) {
		case string, bool:
			return true
		case float64:
			return !math.IsNaN(v) && !math.IsInf(v, 0)
		}
	}
	return false
}
