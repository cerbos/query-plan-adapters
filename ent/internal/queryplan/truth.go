// Copyright 2021-2027 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

package queryplan

// Spelling a three-valued predicate once.
//
// A collection macro asks its body several questions per element ("is it TRUE here?", "is it FALSE
// here?"), and a ternary asks its condition two. Asking each of the whole text — `(body) IS TRUE`
// in one subquery, `(body) IS FALSE` in another — spells the body once per question, and a body
// that is itself a macro or a ternary is then spelled twice by every one enclosing it: the SQL
// doubles with each level of nesting. Three things keep it linear in the depth instead:
//
//   - exists() and all() are built from two predicates that are never NULL, one holding exactly
//     when the macro is TRUE and one exactly when it is FALSE (triState), and isAs answers a
//     question about such a result by picking one of the two rather than wrapping both;
//   - a body that cannot be read that way, such as an exists_one(), is evaluated once per element
//     and the answers counted over its values (fold);
//   - a ternary names its condition once (ternary).
//
// The second and third change the shape of the SQL, so they apply only where spelling the
// operand again would compound (heavy): everything lighter keeps the plain EXISTS and CASE.

// triState is TRUE where isTrue holds, FALSE where isFalse holds and NULL elsewhere. Neither
// operand may be NULL and the two may not hold together.
func triState(isTrue, isFalse Expr) Expr {
	return Case{
		Whens: []When{
			{Cond: isTrue, Then: BoolConst{V: true}},
			{Cond: isFalse, Then: BoolConst{V: false}},
		},
		Exclusive: true,
	}
}

// ternary is `cond ? then : els` with both arms guarded rather than an ELSE: an UNKNOWN condition
// must yield NULL, not the else-branch, so the row stays excluded under both polarities.
func ternary(cond, then, els Expr) Expr {
	switch {
	case structured(cond):
		return Case{
			Whens:     []When{{Cond: isAs(cond, TruthTrue), Then: then}, {Cond: isAs(cond, TruthFalse), Then: els}},
			Exclusive: true,
		}
	case heavy(cond):
		// NOT NOT leaves a boolean as it is and turns any other value SQLite and MySQL read as
		// true into the TRUE the arms compare with.
		return Case{
			Subject:   Not{X: Not{X: cond}},
			Whens:     []When{{Cond: BoolConst{V: true}, Then: then}, {Cond: BoolConst{V: false}, Then: els}},
			Exclusive: true,
		}
	}
	return Case{
		Whens:     []When{{Cond: cond, Then: then}, {Cond: Not{X: cond}, Then: els}},
		Exclusive: true,
	}
}

// heavy reports whether spelling x twice compounds with nesting: it holds more than one
// construct that itself spells an operand of its own twice, or carries a macro body.
func heavy(x Expr) bool {
	return weight(x) > 1
}

// weight counts the constructs in x that spell an operand twice or carry a macro body: a subquery
// with a body, a fold, and a CASE built by ternary or triState.
func weight(x Expr) int {
	n := 0
	switch t := x.(type) {
	case Subquery:
		if t.Where != nil {
			n = 1
		}
	case Fold:
		n = 1
	case Case:
		if t.Exclusive {
			n = 1
		}
	}
	for _, child := range operands(x) {
		n += weight(child)
	}
	return n
}

// operands lists the expressions directly under x.
func operands(x Expr) []Expr {
	switch t := x.(type) {
	case Cmp:
		return []Expr{t.L, t.R}
	case Arith:
		return []Expr{t.L, t.R}
	case Concat:
		return []Expr{t.L, t.R}
	case NotDistinct:
		return []Expr{t.L, t.R}
	case Logic:
		return t.Xs
	case Not:
		return []Expr{t.X}
	case IsNull:
		return []Expr{t.X}
	case TruthTest:
		return []Expr{t.X}
	case Cast:
		return []Expr{t.X}
	case Like:
		return []Expr{t.Receiver, t.Pattern}
	case InList:
		return append([]Expr{t.X}, t.Vs...)
	case Call:
		return t.Args
	case Case:
		var out []Expr
		for _, w := range t.Whens {
			out = append(out, w.Cond, w.Then)
		}
		return appendSet(out, t.Subject, t.Else)
	case Subquery:
		return appendSet(nil, t.Where, t.Select)
	case Fold:
		return []Expr{t.Row, t.Result}
	}
	return nil
}

func appendSet(out []Expr, xs ...Expr) []Expr {
	for _, x := range xs {
		if x != nil {
			out = append(out, x)
		}
	}
	return out
}

// spelledTwice reports whether building something from both answers compounds with nesting, where
// reading the whole of x once would not: the answers together hold more than x does.
func spelledTwice(x Expr, answers ...Expr) bool {
	total := 0
	for _, a := range answers {
		total += weight(a)
	}
	return total > weight(x)+1
}

// fold evaluates body once per row of s and builds the result from counts over its values:
// result is given the function that counts the rows on which the body is a truth value.
func (s scope) fold(body Expr, result func(count func(TruthValue) Expr) Expr) Expr {
	// The element alias is unique in the query, and no scope is folded inside itself.
	alias := s.from[0].Alias + "_values"
	value := Column{Qualifier: alias, Name: FoldValue, Type: ValueBool}
	count := func(want TruthValue) Expr {
		hit := Case{Whens: []When{{Cond: TruthTest{X: value, Want: want}, Then: BoolConst{V: true}}}}
		return Call{Name: FuncCount, Args: []Expr{hit}}
	}
	return Fold{Alias: alias, From: s.from, Correlate: s.correlate, Row: body, Result: result(count)}
}

// some is "the count is not zero".
func some(count Expr) Expr {
	return Cmp{Op: OpGt, L: count, R: Lit{V: float64(0)}}
}

// isAs is a predicate that is never NULL and holds exactly when x is want.
//
// The answer is read off x where x has the structure for it (structured), so that a nested macro
// is not spelled once per question; anything else is tested whole, which is its shortest spelling.
func isAs(x Expr, want TruthValue) Expr {
	if !structured(x) {
		return TruthTest{X: x, Want: want}
	}
	switch t := x.(type) {
	case Subquery:
		return definite(t, want)
	case Not:
		return isAs(t.X, inverse(want))
	case Logic:
		if want == TruthUnknown {
			break
		}
		// AND is TRUE when every operand is and FALSE when any is; OR is the mirror image.
		parts := make([]Expr, 0, len(t.Xs))
		for _, operand := range t.Xs {
			parts = append(parts, isAs(operand, want))
		}
		return combine(t.And == (want == TruthTrue), parts)
	case Case:
		return caseIs(t, want)
	}
	return TruthTest{X: x, Want: want}
}

// structured reports whether x is an EXISTS, or a tri-state, reached through nothing but NOT, AND,
// OR and the arms of a CASE whose conditions exclude each other: the shapes isAs reads through.
func structured(x Expr) bool {
	switch t := x.(type) {
	case Subquery:
		return t.Kind == SubqueryExists
	case Not:
		return structured(t.X)
	case Logic:
		for _, operand := range t.Xs {
			if structured(operand) {
				return true
			}
		}
	case Case:
		if !t.Exclusive && len(t.Whens) != 1 {
			return false
		}
		if t.Subject != nil && structured(t.Subject) {
			return true
		}
		for _, w := range t.Whens {
			if structured(w.Cond) || structured(w.Then) {
				return true
			}
		}
		return t.Else != nil && structured(t.Else)
	}
	return false
}

// caseIs is isAs over a CASE no two of whose arms are taken together: the arms that can give
// want, each under its own condition, and the ELSE under none of them.
func caseIs(c Case, want TruthValue) Expr {
	terms := make([]Expr, 0, len(c.Whens)+1)
	noArm := make([]Expr, 0, len(c.Whens))
	for _, w := range c.Whens {
		taken := armTaken(c, w)
		noArm = append(noArm, complement(taken))
		if arm, possible := armIs(w.Then, want); possible {
			terms = append(terms, and(append([]Expr{taken}, arm...)...))
		}
	}
	if arm, possible := armIs(c.Else, want); possible {
		terms = append(terms, and(append(noArm, arm...)...))
	}
	return or(terms...)
}

// armTaken is the never-NULL condition under which a CASE takes the arm w. The subject of a
// simple CASE is only ever compared with a boolean constant (ternary).
func armTaken(c Case, w When) Expr {
	if c.Subject == nil {
		return isAs(w.Cond, TruthTrue)
	}
	if constant, ok := w.Cond.(BoolConst); ok {
		return isAs(c.Subject, truthOfBool(constant.V))
	}
	return TruthTest{X: NotDistinct{L: c.Subject, R: w.Cond}, Want: TruthTrue}
}

// armIs is what one arm of a CASE adds to the condition it is taken under for the CASE to be
// want: nothing for a constant that is want, and possible false for a constant that is not. A nil
// arm is the missing ELSE, which is NULL.
func armIs(arm Expr, want TruthValue) (conjuncts []Expr, possible bool) {
	switch t := arm.(type) {
	case nil:
		return nil, want == TruthUnknown
	case BoolConst:
		return nil, want == truthOfBool(t.V)
	case Lit:
		switch v := t.V.(type) {
		case nil:
			return nil, want == TruthUnknown
		case bool:
			return nil, want == truthOfBool(v)
		}
	}
	return []Expr{isAs(arm, want)}, true
}

// definite is isAs over a predicate that is never NULL.
func definite(x Expr, want TruthValue) Expr {
	switch want {
	case TruthTrue:
		return x
	case TruthFalse:
		return Not{X: x}
	default:
		return BoolConst{V: false}
	}
}

// complement negates a predicate isAs built, which is never NULL. The negation is pushed down to
// the tests and the EXISTS the predicate is made of, so that each stays a question with a yes or
// no answer in every dialect (TruthTest.Negate).
func complement(x Expr) Expr {
	switch t := x.(type) {
	case Not:
		return t.X
	case BoolConst:
		return BoolConst{V: !t.V}
	case TruthTest:
		t.Negate = !t.Negate
		return t
	case IsNull:
		t.Negate = !t.Negate
		return t
	case Logic:
		parts := make([]Expr, 0, len(t.Xs))
		for _, operand := range t.Xs {
			parts = append(parts, complement(operand))
		}
		return Logic{And: !t.And, Xs: parts}
	}
	return Not{X: x}
}

func inverse(want TruthValue) TruthValue {
	switch want {
	case TruthTrue:
		return TruthFalse
	case TruthFalse:
		return TruthTrue
	default:
		return want
	}
}

func truthOfBool(v bool) TruthValue {
	if v {
		return TruthTrue
	}
	return TruthFalse
}
