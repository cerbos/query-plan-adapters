// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

package queryplan

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	enginev1 "github.com/cerbos/cerbos/api/genpb/cerbos/engine/v1"
)

// NullRepresentation declares how the caller represents a NULL column when building the
// attributes it sends to check().
//
// The planner emits the same `eq(attr, null)` node either way, so the plan cannot reveal which
// convention is in use and the adapter has to be told. See
// https://github.com/cerbos/query-plan-adapters/issues/302.
type NullRepresentation uint8

const (
	// NullExplicit means a NULL column is sent as an explicit null attribute. CEL compares
	// `null == null`, so IS NULL selects exactly the rows check() allows. This is the default
	// and the historical translation.
	NullExplicit NullRepresentation = iota
	// NullOmitted means a NULL column sends no attribute at all. CEL then raises a
	// missing-attribute error, which Cerbos treats as a deny, so a filter that *selects* NULL
	// rows returns rows the PDP denies. Null comparison operands are rejected rather than
	// translated.
	NullOmitted
)

// Options configures a translation.
type Options struct {
	// RootTable qualifies columns on the resource table being filtered.
	RootTable string
	// NullRepresentation declares the caller's NULL convention.
	NullRepresentation NullRepresentation
}

// Build lowers a plan condition into the abstract expression tree.
func Build(cond *enginev1.PlanResourcesFilter_Expression_Operand, m Mapper, opts Options) (Expr, error) {
	root, err := decodeOperand(cond)
	if err != nil {
		return nil, err
	}

	if strings.HasPrefix(opts.RootTable, aliasPrefix) {
		return nil, fmt.Errorf(
			"resource table %q collides with the %q prefix reserved for generated subquery aliases",
			opts.RootTable, aliasPrefix,
		)
	}

	m = guardedMapper{parent: m}

	// Always: the call-level option is only the fallback now, and an attribute can declare
	// NullConventionOmitted while the call declares NullExplicit.
	if err := assertNoNullOperands(root, m, opts.NullRepresentation); err != nil {
		return nil, err
	}

	b := &builder{opts: opts}
	return b.predicate(root, rootMapper{parent: m, table: opts.RootTable}, false)
}

type builder struct {
	opts   Options
	aliasN int
}

// aliasPrefix names the aliases generated for correlated subqueries. A caller whose resource table
// is itself named with this prefix is rejected up front: an inner alias would shadow the outer
// table, the correlation would compare the subquery's own row against itself, and the filter would
// match rows the PDP denies — silently, since the SQL stays valid.
const aliasPrefix = "cerbos_rel_"

func (b *builder) newAlias() string {
	b.aliasN++
	return aliasPrefix + strconv.Itoa(b.aliasN)
}

// Operand counts the planner emits for the shapes this translator understands. Naming them keeps
// the arity checks self-describing at the call sites, which are otherwise a wall of integers.
const (
	unaryOperands   = 1
	binaryOperands  = 2
	ternaryOperands = 3
)

var comparisonOps = map[string]CmpOp{
	"eq": OpEq, "ne": OpNe, "lt": OpLt, "le": OpLe, "gt": OpGt, "ge": OpGe,
}

// binaryOperators lowers the non-comparison binary operators once binaryPredicate has resolved
// and normalised their operands. Adding a binary operator is one entry here.
var binaryOperators = map[string]func(l, r value) (Expr, error){
	"in":           membership,
	"contains":     func(l, r value) (Expr, error) { return stringMatch(l, r, true, true) },
	"startsWith":   func(l, r value) (Expr, error) { return stringMatch(l, r, false, true) },
	"endsWith":     func(l, r value) (Expr, error) { return stringMatch(l, r, true, false) },
	"ancestorOf":   ancestorOf,
	"descendentOf": descendentOf,
	"overlaps":     hierarchyOverlaps,
}

var arithmeticOps = map[string]ArithOp{
	"add": OpAdd, "sub": OpSub, "mult": OpMult, "div": OpDiv, "mod": OpMod,
}

// Operators whose second operand is a lambda binding an iteration variable.
var lambdaBinding = map[string]bool{
	"exists": true, "exists_one": true, "all": true, "filter": true, "map": true,
}

// Collection macros that fold into a flat boolean combination of their per-element bodies when the
// collection is a literal value list; exists_one folds into a strict count of them (strictlyOne).
var foldable = map[string]bool{"exists": true, "all": true, "exists_one": true}

// Operators that yield a list rather than a boolean, so are a type error in boolean position.
var collectionValued = map[string]bool{"filter": true, "map": true, "except": true, "intersect": true}

// predicate lowers a node in boolean position. negated is threaded down rather than wrapped
// around the result so that collection macros can push the polarity through the macro itself:
// !exists(body) == all(!body). Applying a SQL NOT around a macro that had already decayed an
// evaluation error to FALSE would turn a deny into an allow.
func (b *builder) predicate(n *node, m Mapper, negated bool) (Expr, error) {
	switch {
	case n.isVariable():
		return b.variablePredicate(n, m, negated)

	case n.isValue():
		truthy, ok := n.value.(bool)
		if !ok {
			return nil, fmt.Errorf("non-boolean constant %v in a boolean position", n.value)
		}
		return BoolConst{V: truthy != negated}, nil

	case collectionValued[n.operator]:
		// A list in boolean position is a CEL type error, which denies the row under both
		// polarities; it is one UNKNOWN, as the planner's `||` and `&&` absorb it. A filter or map
		// is still translated first, so a shape inside it this adapter cannot read is refused.
		if n.operator == "filter" || n.operator == "map" {
			if _, err := b.value(n, m); err != nil {
				return nil, err
			}
		}
		return Lit{V: nil}, nil

	case lambdaBinding[n.operator]:
		return b.collectionMacro(n, m, negated)
	}

	if _, ok := comparisonOps[n.operator]; ok {
		return b.binaryPredicate(n, m, negated)
	}
	if _, ok := binaryOperators[n.operator]; ok {
		return b.binaryPredicate(n, m, negated)
	}

	switch n.operator {
	case "and", "or":
		return b.logicPredicate(n, m, negated)

	case "not":
		if len(n.operands) != unaryOperands {
			return nil, fmt.Errorf("'not' requires exactly one operand")
		}
		return b.predicate(n.operands[0], m, !negated)

	case "if":
		return b.ternaryPredicate(n, m, negated)

	case "has":
		return b.presence(n, m, negated)

	case "hasIntersection":
		return b.hasIntersection(n, m, negated)

	case "index", "get-field":
		return b.elementPredicate(n, m, negated)

	case "isSubset":
		return b.isSubset(n, m, negated)

	case "matches":
		return b.matches(n, m, negated)

	case "lambda":
		return nil, fmt.Errorf("lambda expression outside a collection macro")
	}

	return nil, fmt.Errorf("unsupported operator: %s", n.operator)
}

// variablePredicate lowers a bare boolean attribute used as a conjunct, e.g. `R.attr.aBool`.
func (b *builder) variablePredicate(n *node, m Mapper, negated bool) (Expr, error) {
	if entry, ok := m.Resolve(n.variable); ok && entry.ValueType != ValueDefault && entry.ValueType != ValueBool {
		// A column declared another type is a CEL type error: one UNKNOWN, which `&&` and `||` absorb as CEL does.
		return Lit{V: nil}, nil
	}
	v, err := b.resolveVariable(n.variable, m)
	if err != nil {
		return nil, err
	}
	return negatedExpr(v, negated)
}

// logicPredicate lowers `and` and `or`, by De Morgan under negation: !(a AND b) == !a OR !b.
func (b *builder) logicPredicate(n *node, m Mapper, negated bool) (Expr, error) {
	if len(n.operands) == 0 {
		return nil, fmt.Errorf("'%s' requires at least one operand", n.operator)
	}
	parts := make([]Expr, 0, len(n.operands))
	for _, child := range n.operands {
		p, err := b.predicate(child, m, negated)
		if err != nil {
			return nil, err
		}
		parts = append(parts, p)
	}
	if (n.operator == "and") != negated {
		return and(parts...), nil
	}
	return or(parts...), nil
}

// elementPredicate lowers a boolean element read by position, `R.attr.aBoolList[0]` as a conjunct.
func (b *builder) elementPredicate(n *node, m Mapper, negated bool) (Expr, error) {
	v, err := b.value(n, m)
	if err != nil {
		return nil, err
	}
	if p, ok := v.(positionalElement); ok {
		if kind := scalarKind(p.element); kind != "" && kind != "bool" {
			// A non-boolean element in boolean position is a CEL type error.
			return Lit{V: nil}, nil
		}
		return negate(p.decided(p.element), negated), nil
	}
	return negatedExpr(v, negated)
}

// ternaryPredicate lowers `if(cond, then, else)` used directly as a predicate.
//
// Each branch is guarded by the (un)satisfied condition rather than using ELSE, so an UNKNOWN
// condition leaves both arms unselected and the CASE yields NULL. That keeps the row excluded
// under both polarities, matching CEL treating the missing attribute as an error (a deny).
func (b *builder) ternaryPredicate(n *node, m Mapper, negated bool) (Expr, error) {
	if len(n.operands) != ternaryOperands {
		return nil, fmt.Errorf("'if' requires exactly three operands")
	}
	cond, err := b.predicate(n.operands[0], m, false)
	if err != nil {
		return nil, err
	}
	thenExpr, err := b.predicate(n.operands[1], m, negated)
	if err != nil {
		return nil, err
	}
	elseExpr, err := b.predicate(n.operands[2], m, negated)
	if err != nil {
		return nil, err
	}
	return ternary(cond, thenExpr, elseExpr), nil
}

// binaryPredicate lowers the comparisons and binaryOperators.
func (b *builder) binaryPredicate(n *node, m Mapper, negated bool) (Expr, error) {
	if len(n.operands) != binaryOperands {
		return nil, fmt.Errorf(
			"expected a binary operation: op = %q, # of operands = %d", n.operator, len(n.operands),
		)
	}

	if out, ok, err := b.rewrittenBinary(n, m, negated); err != nil || ok {
		return out, err
	}

	left, right := n.operands[0], n.operands[1]
	if cmpOp, comparison := comparisonOps[n.operator]; comparison {
		return b.comparison(cmpOp, left, right, m, negated)
	}
	if n.operator == "in" {
		return b.membershipPredicate(left, right, m, negated)
	}

	// Every other operator keeps its wire (source) order: a receiver-style string match would
	// otherwise swap haystack and needle.
	lv, rv, err := b.values(left, right, m)
	if err != nil {
		return nil, err
	}
	out, err := binaryOperators[n.operator](lv, rv)
	if err != nil {
		return nil, err
	}
	return negate(out, negated), nil
}

// values lowers two operands in value position, left first.
func (b *builder) values(left, right *node, m Mapper) (lv, rv value, err error) {
	if lv, err = b.value(left, m); err != nil {
		return nil, nil, err
	}
	rv, err = b.value(right, m)
	return lv, rv, err
}

// comparison lowers eq, ne and the four orderings.
//
// The planner preserves policy source order, so `1 < R.attr.x` arrives value-first and must
// translate as `x > 1`, not `x < 1` (cerbos/query-plan-adapters#257). A comparison normalises to
// column-first by mirroring (eq/ne mirror to themselves).
func (b *builder) comparison(op CmpOp, left, right *node, m Mapper, negated bool) (Expr, error) {
	if bareTemporalPair(left, right, m) {
		return nil, fmt.Errorf("bare temporal attributes compare RFC 3339 strings in CEL; stored timestamps lose the original spelling; use timestamp() on both operands")
	}
	if left.isValue() && right.isVariable() {
		left, right = right, left
		op = op.Mirror()
	}
	if out, ok, err := b.bareTemporalAgainstTimestamp(op, left, right, m); err != nil || ok {
		return negate(out, negated && err == nil), err
	}
	if omittedNullOperand(op, left, right, m) {
		x, err := b.valueExpr(left, m)
		if err != nil {
			return nil, err
		}
		return negate(omittedNullComparison(op, x), negated), nil
	}
	lv, rv, err := b.values(left, right, m)
	if err != nil {
		return nil, err
	}
	out, err := compare(op, lv, rv)
	if err != nil {
		return nil, err
	}
	return negate(out, negated), nil
}

// membershipPredicate lowers `in`. Value-first `in` (`value in R.attr.list`) still means
// membership against the collection, so it is normalised to column-first as a comparison is.
func (b *builder) membershipPredicate(left, right *node, m Mapper, negated bool) (Expr, error) {
	if out, ok, err := b.membershipOverStored(left, right, m, negated); err != nil || ok {
		return out, err
	}
	if left.isValue() && right.isVariable() {
		left, right = right, left
	}
	if neverNull(left) {
		var emptied bool
		if right, emptied = withoutNullMembers(right); emptied {
			return b.inNoMembers(left, m, negated)
		}
	}
	lv, rv, err := b.values(left, right, m)
	if err != nil {
		return nil, err
	}
	var out Expr
	switch haystack := rv.(type) {
	case deferredCollection:
		out, err = b.membershipInDeferred(lv, haystack)
	case listValue:
		out, err = membershipInList(lv, haystack)
	default:
		out, err = membership(lv, rv)
	}
	if err != nil {
		return nil, err
	}
	return negate(out, negated), nil
}

// bareTemporalPair reports whether both operands are mapped attributes and either is stored as a
// timestamp.
func bareTemporalPair(left, right *node, m Mapper) bool {
	if !left.isVariable() || !right.isVariable() {
		return false
	}
	l, lok := m.Resolve(left.variable)
	r, rok := m.Resolve(right.variable)
	return lok && rok && (l.ValueType == ValueTimestamp || r.ValueType == ValueTimestamp)
}

// liftTernaryAgainstNull rewrites `if(c, a, b) == null` (or `!=`, either order) as
// `if(c, a == null, b == null)`. One CASE is NULL both where an arm is null and where the
// condition or the chosen arm errors, so IS NULL over it returns rows CEL denies; compared arm by
// arm, each branch keeps its own null convention and an erroring condition stays UNKNOWN.
func liftTernaryAgainstNull(n *node) (*node, bool) {
	if !n.isExpr() || (n.operator != "eq" && n.operator != "ne") || len(n.operands) != 2 {
		return n, false
	}
	for i, operand := range n.operands {
		other := n.operands[1-i]
		if !operand.isExpr() || operand.operator != "if" || len(operand.operands) != ternaryOperands ||
			!other.isValue() || other.value != nil {
			continue
		}
		withArm := func(arm *node) *node {
			operands := slices.Clone(n.operands)
			operands[i] = arm
			return &node{kind: nodeExpression, operator: n.operator, operands: operands}
		}
		return &node{kind: nodeExpression, operator: "if", operands: []*node{
			operand.operands[0], withArm(operand.operands[1]), withArm(operand.operands[2]),
		}}, true
	}
	return n, false
}

// rewrittenBinary lowers the binary shapes that translate as another node. SQL has no list
// operand, so a ternary yielding a list is lifted above the comparison, an emptiness test of a set
// function becomes the predicate it is equivalent to, and a whole-list equality or a map-literal
// lookup becomes the tests it stands for.
func (b *builder) rewrittenBinary(n *node, m Mapper, negated bool) (Expr, bool, error) {
	lifted, ok := liftListTernary(n)
	if !ok {
		lifted, ok = liftTernaryAgainstNull(n)
	}
	if ok {
		out, err := b.ternaryPredicate(lifted, m, negated)
		return out, true, err
	}
	rewritten, ok := emptyListComparison(n)
	if !ok {
		var err error
		if rewritten, ok, err = wholeListEquality(n, m); err != nil {
			return nil, false, err
		}
	}
	if ok {
		out, err := b.predicate(rewritten, m, negated)
		return out, true, err
	}
	if cmpOp, ok := comparisonOps[n.operator]; ok {
		if out, ok, err := b.mapLiteralLookup(cmpOp, n, m); err != nil || ok {
			return negate(out, negated && err == nil), ok, err
		}
	}
	return nil, false, nil
}

// membershipOverStored lowers `x in <collection>` where the collection is stored in another
// table, which needs a correlated subquery, not an IN list. It runs before the value-first
// normalisation, which would otherwise move the collection out of the operand position CEL puts
// it in and leave the relation unrecognised (`null in R.attr.tagNames`).
func (b *builder) membershipOverStored(left, right *node, m Mapper, negated bool) (Expr, bool, error) {
	if parts, ok := concatenatedHaystack(m, right); ok {
		disjuncts := make([]*node, 0, len(parts))
		for _, part := range parts {
			disjuncts = append(disjuncts, exprNode("in", left, part))
		}
		out, err := b.predicate(exprNode("or", disjuncts...), m, negated)
		return out, true, err
	}
	needle := left
	rel, parent, ok := relationFor(m, right)
	if !ok {
		needle = right
		rel, parent, ok = relationFor(m, left)
	}
	if ok {
		out, err := b.membershipOverRelation(needle, rel, parent, m, negated)
		return out, true, err
	}
	// `in` over a scalar is a CEL error, which the enclosing && and || absorb as UNKNOWN does.
	if isScalarColumn(m, right) {
		return Lit{V: nil}, true, nil
	}
	return nil, false, nil
}

// valueExpr lowers a node in value position to a plain expression.
func (b *builder) valueExpr(n *node, m Mapper) (Expr, error) {
	v, err := b.value(n, m)
	if err != nil {
		return nil, err
	}
	return asExpr(v)
}

// inNoMembers lowers a never-null needle tested against a list of only nulls: FALSE where the
// needle evaluates, UNKNOWN where it errors.
func (b *builder) inNoMembers(left *node, m Mapper, negated bool) (Expr, error) {
	x, err := b.valueExpr(left, m)
	if err != nil {
		return nil, err
	}
	return negate(Case{Whens: []When{{Cond: IsNull{X: x, Negate: true}, Then: BoolConst{V: false}}}}, negated), nil
}

// nullFreeOperators yield a CEL value that is never null: an error, which SQL holds as NULL,
// must not reach an IS NULL test.
var nullFreeOperators = map[string]bool{
	"add": true, "sub": true, "mult": true, "div": true, "mod": true, "size": true,
	"int": true, "double": true, "string": true, "not": true, "and": true, "or": true,
	"eq": true, "ne": true, "lt": true, "le": true, "gt": true, "ge": true, "in": true,
	"contains": true, "startsWith": true, "endsWith": true, "matches": true,
	"exists": true, "exists_one": true, "all": true, "hasIntersection": true,
	"upperAscii": true, "lowerAscii": true, "trim": true, "replace": true, "substring": true,
	"charAt": true, "indexOf": true, "lastIndexOf": true,
}

// neverNull reports whether n always evaluates to a non-null value or an error.
func neverNull(n *node) bool {
	switch {
	case n.isValue():
		return n.value != nil
	case n.isVariable():
		return false
	case n.operator == "if" && len(n.operands) == ternaryOperands:
		return neverNull(n.operands[1]) && neverNull(n.operands[2])
	}
	return nullFreeOperators[n.operator]
}

// nullMeansError reports whether SQL NULL from n can only stand for a CEL error: a ternary whose
// branches cannot yield null is NULL only where its condition or a branch errors.
func nullMeansError(n *node, m Mapper, rep NullRepresentation) bool {
	switch {
	case n.isVariable():
		if entry, ok := m.Resolve(n.variable); ok && entry.NullConvention != NullConventionUnset {
			return entry.NullConvention == NullConventionOmitted
		}
		return rep == NullOmitted
	case n.isExpr() && n.operator == "if" && len(n.operands) == ternaryOperands:
		return nullMeansError(n.operands[1], m, rep) && nullMeansError(n.operands[2], m, rep)
	}
	return neverNull(n)
}

// withoutNullMembers drops the null members of a literal list, which a never-null needle cannot
// equal, and reports whether none are left.
func withoutNullMembers(n *node) (*node, bool) {
	members, ok := n.value.([]any)
	if !n.isValue() || !ok || !slices.Contains(members, nil) {
		return n, false
	}
	kept := slices.DeleteFunc(slices.Clone(members), func(v any) bool { return v == nil })
	return &node{kind: nodeValue, value: kept}, len(kept) == 0
}

// membershipOverRelation lowers `<value> in R.attr.<collection>` where the collection is stored in
// a related table.
func (b *builder) membershipOverRelation(needle *node, rel *Relation, parent string, m Mapper, negated bool) (Expr, error) {
	if rel.Field == nil {
		return nil, fmt.Errorf(
			"membership against a relation requires the relation to map its element column " +
				"(set Field on the relation)",
		)
	}

	needleValue, err := b.value(needle, m)
	if err != nil {
		return nil, err
	}

	alias := b.newAlias()
	elementCol := elementColumn(alias, rel.Field)

	omitted := b.opts.NullRepresentation == NullOmitted
	if needle.isVariable() {
		if entry, ok := m.Resolve(needle.variable); ok && entry.NullConvention != NullConventionUnset {
			omitted = entry.NullConvention == NullConventionOmitted
		}
	}
	nullSafe := !omitted || rel.Field.NullConvention == NullConventionExplicit
	body, err := b.elementMatches(elementCol, needleValue, nullSafe)
	if err != nil {
		return nil, err
	}

	// Membership is an `exists` fold, so it carries the same three-valued semantics: a NULL
	// element makes the comparison UNKNOWN, which must stay UNKNOWN rather than decaying to
	// false — otherwise `!(x in tagNames)` would allow a row the PDP denies.
	result := b.triStateExists(rel, alias, parent, body, existsSemantics, negated)
	if needleExpr, ok := needleValue.(Expr); ok && (omitted || nullMeansError(needle, m, b.opts.NullRepresentation)) {
		return Case{Whens: []When{{Cond: IsNull{X: needleExpr, Negate: true}, Then: result}}}, nil
	}
	return result, nil
}

// elementColumn is a relation's element column as seen from inside its subquery.
//
// It keeps the element's declared type so a literal of another type is answered as CEL answers
// it — `"2" in [2]` is false — rather than handed to an engine that coerces '2' onto a numeric
// column, or 'true' onto a boolean one. It keeps the element's null convention too: a NULL element
// declared explicit is a real null member, which CEL's `"x" == null` answers false, not UNKNOWN —
// otherwise `!("x" in list)` would drop a row whose list holds a null and no "x".
func elementColumn(alias string, field *Entry) Column {
	return Column{
		Qualifier: alias, Name: field.Column, Type: field.ValueType,
		ExplicitNull: field.NullConvention == NullConventionExplicit,
		NotNull:      field.NotNull,
	}
}

// elementMatches builds the per-element predicate for membership against a stored collection.
//
// The corpus sends collection projections such as `tagNames` under the EXPLICIT-null convention,
// so a NULL element is a real null member rather than a missing one and `null in tagNames` has to
// be true. SQL equality never matches two NULLs, so the both-null case is spelled out — and only
// when the needle is itself a column, since a literal null needle collapses to a plain IS NULL.
func (b *builder) elementMatches(element Column, needle value, nullSafe bool) (Expr, error) {
	if needle == nil {
		return IsNull{X: element}, nil
	}

	needleExpr, isColumn := needle.(Column)
	if !isColumn {
		return compare(OpEq, element, needle)
	}

	// Collection elements are explicit values. The outer membership guard preserves
	// a missing needle before this definite per-element equality is evaluated.

	untyped := undeclaredColumn(element) && undeclaredColumn(needleExpr)
	if !nullSafe {
		return Cmp{Op: OpEq, L: element, R: needleExpr, Untyped: untyped}, nil
	}
	return NotDistinct{L: element, R: needleExpr, Untyped: untyped}, nil
}

// macroSemantics captures the truth table of a collection macro.
type macroSemantics struct {
	// witness is the per-element state that decides the macro outright, and the macro's value
	// when such an element exists. The macro has the opposite value when every element does, an
	// empty collection included, and is UNKNOWN otherwise.
	witness TruthValue
}

var (
	// exists is `||` folded: a true element absorbs errors, otherwise an erroring element makes
	// the whole macro an error.
	existsSemantics = macroSemantics{witness: TruthTrue}
	// all is `&&` folded: a false element absorbs errors, otherwise an erroring element makes the
	// whole macro an error.
	allSemantics = macroSemantics{witness: TruthFalse}
)

// scope is the FROM list and correlation predicate of a subquery over a relation — everything
// every shape built on that relation shares, so each shape only has to say what it asks of it.
type scope struct {
	correlate Expr
	from      []FromItem
}

// exists is `EXISTS (SELECT 1 FROM <scope> WHERE <correlate> AND where)`.
func (s scope) exists(where Expr) Subquery {
	return Subquery{Kind: SubqueryExists, From: s.from, Correlate: s.correlate, Where: where}
}

// count is `(SELECT COUNT(*) FROM <scope> WHERE <correlate> AND where)`; a nil where counts every
// correlated row.
func (s scope) count(where Expr) Subquery {
	return Subquery{Kind: SubqueryCount, From: s.from, Correlate: s.correlate, Where: where}
}

// relationScope resolves a relation into the scope of a subquery over it. Intermediate hops are
// joined inside the subquery; only the parent row correlates out.
func (b *builder) relationScope(rel *Relation, alias, parent string) scope {
	from := []FromItem{{Table: rel.Table, Alias: alias}}
	preds := appendRestrictions(nil, alias, rel.SubqueryFilter)
	return b.joinHops(rel, parent, alias, from, preds)
}

// joinHops appends rel.Via's intermediate tables to a subquery's FROM list, joining each to the
// table one step further in (inner), and finally correlates the outermost table with the parent
// row. An empty inner means there is no element table to join the first hop to — the hop-only
// chain hopsExist builds.
func (b *builder) joinHops(rel *Relation, parent, inner string, from []FromItem, preds []Expr) scope {
	for _, hop := range rel.Via {
		hopAlias := b.newAlias()
		from = append(from, FromItem{Table: hop.Table, Alias: hopAlias})
		if inner != "" {
			preds = append(preds, Cmp{
				Op: OpEq,
				L:  Column{Qualifier: inner, Name: hop.ChildColumn},
				R:  Column{Qualifier: hopAlias, Name: hop.JoinColumn},
			})
		}
		// A hop the application's own reads hide is a hop that does not exist as far as the
		// resource attributes are concerned, so every subquery over it carries the restriction.
		preds = appendRestrictions(preds, hopAlias, hop.SubqueryFilter)
		inner = hopAlias
	}

	preds = append(preds, Cmp{
		Op: OpEq,
		L:  Column{Qualifier: inner, Name: rel.TargetColumn},
		R:  Column{Qualifier: parent, Name: rel.SourceColumn},
	})

	return scope{from: from, correlate: and(preds...)}
}

// appendRestrictions lowers the caller-declared store-side predicates for one table into the
// conjunction that correlates its subquery.
//
// They go in beside the join rather than around the subquery so every shape built on the scope —
// the truth witnesses, the UNKNOWN witness, the counts, the hop guard — inherits them without
// each one having to remember to.
func appendRestrictions(preds []Expr, alias string, restrictions []Restriction) []Expr {
	for _, r := range restrictions {
		col := Column{Qualifier: alias, Name: r.Column}
		switch r.Op {
		case RestrictEq:
			preds = append(preds, Cmp{Op: OpEq, L: col, R: Lit{V: r.Value}})
		case RestrictNe:
			preds = append(preds, Cmp{Op: OpNe, L: col, R: Lit{V: r.Value}})
		case RestrictIsNull:
			preds = append(preds, IsNull{X: col})
		case RestrictIsNotNull:
			preds = append(preds, IsNull{X: col, Negate: true})
		case RestrictIn, RestrictNotIn:
			// CEL's own identities: membership in an empty list is false, so an empty IN hides
			// every row and an empty NOT IN hides none. Spelling them as constants also keeps
			// the renderer away from `IN ()`, which is a syntax error.
			if len(r.Values) == 0 {
				preds = append(preds, BoolConst{V: r.Op == RestrictNotIn})
				continue
			}
			vs := make([]Expr, 0, len(r.Values))
			for _, v := range r.Values {
				vs = append(vs, Lit{V: v})
			}
			in := Expr(InList{X: col, Vs: vs})
			if r.Op == RestrictNotIn {
				in = Not{X: in}
			}
			preds = append(preds, in)
		}
	}
	return preds
}

// hopsExist builds "every intermediate table of a flattened chain has a row", or nil when the
// relation is direct.
//
// CEL cannot dot through a list, so each `Via` hop of `mainCategory.subCategories` stands for a
// to-ONE parent: when it is absent the caller sends no attribute at all and CEL raises a
// missing-path error, which denies. A subquery rooted at the resource row cannot see the
// difference — an absent parent and a childless parent both return nothing — so `all` reads TRUE,
// `!exists` reads TRUE and the count reads 0, each admitting rows the PDP denies
// (cerbos/query-plan-adapters#309). Requiring the hops separately restores the distinction:
// guarded expressions become UNKNOWN, which excludes the row under BOTH polarities.
func (b *builder) hopsExist(rel *Relation, parent string) Expr {
	if len(rel.Via) == 0 {
		return nil
	}
	// The same hop joins and restrictions relationScope builds, minus the element table: hop i's
	// ChildColumn lives on the previous hop here, and the first hop has nothing further in.
	return b.joinHops(rel, parent, "", nil, nil).exists(nil)
}

// requireHops makes expr UNKNOWN unless every intermediate to-one hop exists. The CASE has no
// ELSE on purpose: a missing hop yields NULL, and NOT NULL is still NULL.
func (b *builder) requireHops(rel *Relation, parent string, expr Expr) Expr {
	guard := b.hopsExist(rel, parent)
	if guard == nil {
		return expr
	}
	return Case{Whens: []When{{Cond: guard, Then: expr}}}
}

// triStateExists builds the CASE that preserves CEL's three states across a correlated subquery.
func (b *builder) triStateExists(rel *Relation, alias, parent string, body Expr, sem macroSemantics, negated bool) Expr {
	s := b.relationScope(rel, alias, parent)

	// A body that is never NULL has no erroring element to look for.
	if neverNullExpr(body, nil) {
		var plain Expr = s.exists(body)
		if sem.witness == TruthFalse {
			plain = Not{X: s.exists(Not{X: body})}
		}
		return negate(b.requireHops(rel, parent, plain), negated)
	}

	// `exists` is TRUE when some element is and FALSE when every element is; `all` is the mirror
	// image. Each half asks the body one question, so a body that is itself such a macro is
	// spelled once per half whatever the depth (truth.go).
	decided, opposite := isAs(body, sem.witness), isAs(body, inverse(sem.witness))
	var result Expr
	switch {
	case spelledTwice(body, decided, opposite):
		result = s.fold(body, func(count func(TruthValue) Expr) Expr {
			return Case{
				Whens: []When{
					{Cond: some(count(sem.witness)), Then: BoolConst{V: sem.witness == TruthTrue}},
					{Cond: some(count(TruthUnknown)), Then: Lit{V: nil}},
				},
				Else: BoolConst{V: sem.witness != TruthTrue},
			}
		})
	case sem.witness == TruthTrue:
		result = triState(s.exists(decided), Not{X: s.exists(complement(opposite))})
	default:
		result = triState(Not{X: s.exists(complement(opposite))}, s.exists(decided))
	}

	// An absent to-one parent must stay UNKNOWN rather than reaching the empty-collection
	// answer, which `all` reads as TRUE and `!exists` inverts into an allow (#309).
	return negate(b.requireHops(rel, parent, result), negated)
}

// exactlyOne is exists_one over a relation: it never absorbs an erroring element, so the UNKNOWN
// witness is checked first and only then is the exact-one count decided. The caller keeps an
// absent to-one parent UNKNOWN, or `!exists_one(chain, ...)` reads the empty tail as a determined
// false and inverts into an allow (#309).
func exactlyOne(s scope, body Expr) Expr {
	if neverNullExpr(body, nil) {
		return Cmp{Op: OpEq, L: s.count(body), R: Lit{V: float64(1)}}
	}
	one := Lit{V: float64(1)}
	erroring, matching := isAs(body, TruthUnknown), isAs(body, TruthTrue)
	if spelledTwice(body, erroring, matching) {
		return s.fold(body, func(count func(TruthValue) Expr) Expr {
			return Case{
				Whens: []When{
					{Cond: some(count(TruthUnknown)), Then: Lit{V: nil}},
					{Cond: Cmp{Op: OpEq, L: count(TruthTrue), R: one}, Then: BoolConst{V: true}},
				},
				Else: BoolConst{V: false},
			}
		})
	}
	return Case{
		Whens: []When{
			{Cond: s.exists(erroring), Then: Lit{V: nil}},
			{Cond: Cmp{Op: OpEq, L: s.count(matching), R: one}, Then: BoolConst{V: true}},
		},
		Else: BoolConst{V: false},
	}
}

// collectionMacro lowers exists/all/exists_one (and rejects filter/map).
func (b *builder) collectionMacro(n *node, m Mapper, negated bool) (Expr, error) {
	if len(n.operands) != binaryOperands {
		return nil, fmt.Errorf("'%s' requires exactly two operands", n.operator)
	}
	collection, lambda := n.operands[0], n.operands[1]

	// A literal value list arrives when the planner could not unroll a macro over a known
	// collection (more than 10 elements; cerbos/cerbos#2570, #2817). Fold it here so the
	// translation does not depend on which side of that threshold the collection landed.
	if collection.isValue() {
		return b.foldValueListMacro(n.operator, collection.value, lambda, m, negated)
	}

	if collection.isExpr() && collection.operator == "list" {
		v, err := b.listConstructor(collection, m)
		if err != nil {
			return nil, err
		}
		if l, computed := v.(listValue); computed {
			return b.foldListConstructorMacro(n.operator, l, lambda, m, negated)
		}
		return b.foldValueListMacro(n.operator, v, lambda, m, negated)
	}

	if !collection.isVariable() {
		return nil, fmt.Errorf("'%s' requires a collection attribute or a literal list", n.operator)
	}

	// The lambda is checked before the collection is resolved: a two-variable lambda is refused
	// whatever the collection maps to.
	body, variable, err := lambdaParts(lambda, n.operator)
	if err != nil {
		return nil, err
	}

	entry, err := requireRelation(m, collection.variable)
	if err != nil {
		return nil, err
	}
	rel := entry.Relation

	alias := b.newAlias()
	inner := scopedMapper{variable: variable, relation: rel, alias: alias, parent: m}

	bodyExpr, err := b.predicate(body, inner, false)
	if err != nil {
		return nil, err
	}

	// Built before the switch even though exists and all build their own inside triStateExists:
	// building a scope numbers the aliases of a chain's hops, so moving this would renumber the
	// generated aliases in the emitted SQL.
	s := b.relationScope(rel, alias, entry.Qualifier)

	switch n.operator {
	case "exists":
		return b.triStateExists(rel, alias, entry.Qualifier, bodyExpr, existsSemantics, negated), nil

	case "all":
		return b.triStateExists(rel, alias, entry.Qualifier, bodyExpr, allSemantics, negated), nil

	case "exists_one":
		return negate(b.requireHops(rel, entry.Qualifier, exactlyOne(s, bodyExpr)), negated), nil

	case "filter", "map":
		return nil, fmt.Errorf(
			"'%s' produces a collection rather than a boolean; it only translates inside size() "+
				"or hasIntersection(), which give the collection a scalar meaning",
			n.operator,
		)
	}

	return nil, fmt.Errorf("unsupported collection operator: %s", n.operator)
}

// foldValueListMacro folds a macro whose collection operand is a literal value list.
//
// Each substituted body goes back through the ordinary traversal, so comparison semantics —
// three-valued NULL handling, value-first mirroring — are identical to a chain the planner
// unrolled itself.
func (b *builder) foldValueListMacro(operator string, elements any, lambda *node, m Mapper, negated bool) (Expr, error) {
	if !foldable[operator] {
		return nil, fmt.Errorf(
			"%s over a literal collection value is not supported; only exists() and all() can be "+
				"folded into a flat filter", operator,
		)
	}

	list, ok := elements.([]any)
	if !ok {
		return nil, fmt.Errorf("%s over a literal collection requires a list value", operator)
	}

	body, variable, err := lambdaParts(lambda, operator)
	if err != nil {
		return nil, err
	}

	parts := make([]Expr, 0, len(list))
	for _, element := range list {
		substituted, err := substituteLambdaVariable(body, variable, element)
		if err != nil {
			return nil, err
		}
		p, err := b.predicate(substituted, m, negated && operator != "exists_one")
		if err != nil {
			return nil, err
		}
		parts = append(parts, p)
	}

	// exists() is a disjunction of its bodies and all() a conjunction, swapped under negation
	// (De Morgan). An empty list needs no special case: or() and and() over no parts are CEL's
	// identities, so exists() matches nothing and all() matches everything. exists_one() is a
	// strict count, so its bodies are built unnegated and the count is negated whole.
	if operator == "exists_one" {
		return negate(strictlyOne(parts), negated), nil
	}
	if (operator == "exists") != negated {
		return or(parts...), nil
	}
	return and(parts...), nil
}

// hasIntersection lowers `a.hasIntersection(b)`.
func (b *builder) hasIntersection(n *node, m Mapper, negated bool) (Expr, error) {
	if len(n.operands) != binaryOperands {
		return nil, fmt.Errorf("'hasIntersection' requires exactly two operands")
	}

	left, err := b.foldConstantList(n.operands[0], m)
	if err != nil {
		return nil, err
	}
	right, err := b.foldConstantList(n.operands[1], m)
	if err != nil {
		return nil, err
	}

	// One side must be a literal list for this to become a flat filter; the other may be a
	// relation-backed collection.
	listNode, otherNode := left, right
	if !left.isValue() {
		listNode, otherNode = right, left
	}
	if out, ok, err := b.setPredicate("exists", left, right, m, negated); err != nil || ok {
		return out, err
	}
	// A list() of constants folds to a literal list too.
	if !listNode.isValue() && (!listNode.isExpr() || listNode.operator != "list") {
		return nil, errors.New(
			"hasIntersection translates only a stored list (a relation, or its map() to one field) against " +
				"a literal list, a list() of elements or another stored list",
		)
	}

	listValue, err := b.value(listNode, m)
	if err != nil {
		return nil, err
	}
	list, ok := listValue.([]any)
	if !ok {
		return nil, fmt.Errorf("hasIntersection requires a list value")
	}

	if rel, parent, ok := relationFor(m, otherNode); ok {
		// Any element of the relation that is a member of the literal list witnesses the
		// intersection, so this is an `exists` over the relation.
		if rel.Field == nil {
			return nil, fmt.Errorf(
				"hasIntersection against a relation requires the relation to map its element column",
			)
		}
		return b.membersOf(rel, parent, list, existsSemantics, negated)
	}

	// hasIntersection over a scalar is a CEL error, which the enclosing && and || absorb as UNKNOWN does.
	if isScalarColumn(m, otherNode) {
		return Lit{V: nil}, nil
	}

	otherValue, err := b.value(otherNode, m)
	if err != nil {
		return nil, err
	}

	if deferred, ok := otherValue.(deferredCollection); ok {
		if !deferred.isMap {
			return nil, fmt.Errorf("hasIntersection() over filter() is not supported; project with map() instead")
		}
		return deferred.intersects(list, negated)
	}

	out, err := membership(otherValue, list)
	if err != nil {
		return nil, err
	}
	return negate(out, negated), nil
}

// foldConstantList reads a list() of constant elements as the literal it is: a map literal reaches
// the plan that way.
func (b *builder) foldConstantList(n *node, m Mapper) (*node, error) {
	if !n.isExpr() || n.operator != "list" {
		return n, nil
	}
	v, err := b.listConstructor(n, m)
	if err != nil {
		return nil, err
	}
	if constant, ok := v.([]any); ok {
		return valueNode(constant), nil
	}
	return n, nil
}

// membersOf lowers a macro over rel whose body is each element's membership in list: `exists` is
// hasIntersection and `all` is isSubset.
func (b *builder) membersOf(rel *Relation, parent string, list []any, sem macroSemantics, negated bool) (Expr, error) {
	alias := b.newAlias()
	body, err := membership(elementColumn(alias, rel.Field), list)
	if err != nil {
		return nil, err
	}
	return b.triStateExists(rel, alias, parent, body, sem, negated), nil
}

// intersects is hasIntersection of a map() with a literal list. map() errors on any erroring
// element without absorbing it, so the UNKNOWN guard is checked before the intersection witness.
func (d deferredCollection) intersects(list []any, negated bool) (Expr, error) {
	member, err := membership(d.body, list)
	if err != nil {
		return nil, err
	}
	triState := Case{
		Whens: []When{
			{Cond: d.exists(IsNull{X: d.body}), Then: Lit{V: nil}},
			{Cond: d.exists(isAs(member, TruthTrue)), Then: BoolConst{V: true}},
		},
		Else: BoolConst{V: false},
	}
	return negate(triState, negated), nil
}

// isScalarColumn reports whether n reads one column on its row rather than a collection.
func isScalarColumn(m Mapper, n *node) bool {
	if !n.isVariable() {
		return false
	}
	entry, ok := m.Resolve(n.variable)
	return ok && entry.Relation == nil && entry.Column != ""
}

// deferredCollection is a filter()/map() held until size() or hasIntersection() consumes it.
//
// Neither macro yields a boolean, and SQL has no way to return a collection into an enclosing
// comparison, so lowering them eagerly is impossible. Holding the correlated scope and the
// per-element expression lets the consuming operator build exactly the subquery it needs.
type deferredCollection struct {
	body Expr
	// element is the relation's element column, nil when the relation maps none: what a filter()
	// keeps, and so what membership in its result compares.
	element Expr
	rel     *Relation
	parent  string
	scope
	isMap bool
}

// macro names the CEL macro this collection came from, for error messages.
func (d deferredCollection) macro() string {
	if d.isMap {
		return "map"
	}
	return "filter"
}

func (b *builder) deferredCollection(n *node, m Mapper) (value, error) {
	if len(n.operands) != binaryOperands {
		return nil, fmt.Errorf("'%s' requires exactly two operands", n.operator)
	}
	collection, lambda := n.operands[0], n.operands[1]

	if !collection.isVariable() {
		return nil, fmt.Errorf("'%s' requires a collection attribute", n.operator)
	}
	entry, err := requireRelation(m, collection.variable)
	if err != nil {
		return nil, err
	}
	rel := entry.Relation

	body, variable, err := lambdaParts(lambda, n.operator)
	if err != nil {
		return nil, err
	}

	alias := b.newAlias()
	inner := scopedMapper{variable: variable, relation: rel, alias: alias, parent: m}

	var bodyExpr Expr
	if n.operator == "map" {
		projected, err := b.value(body, inner)
		if err != nil {
			return nil, err
		}
		if bodyExpr, err = asExpr(projected); err != nil {
			return nil, err
		}
	} else if bodyExpr, err = b.predicate(body, inner, false); err != nil {
		return nil, err
	}

	var element Expr
	if rel.Field != nil {
		element = elementColumn(alias, rel.Field)
	}
	return deferredCollection{
		scope: b.relationScope(rel, alias, entry.Qualifier), body: bodyExpr, isMap: n.operator == "map",
		element: element, rel: rel, parent: entry.Qualifier,
	}, nil
}

// value lowers a node in value position.
func (b *builder) value(n *node, m Mapper) (value, error) {
	switch {
	case n.isValue():
		return n.value, nil
	case n.isVariable():
		return b.resolveVariable(n.variable, m)
	}

	switch n.operator {
	case "and", "or", "not":
		return b.predicate(n, m, false)

	case "if":
		return b.ternaryValue(n, m)

	case "hierarchy":
		return b.hierarchy(n, m)

	case "size":
		return b.size(n, m)

	case "index", "get-field":
		return b.index(n, m)

	case "list":
		return b.listConstructor(n, m)

	case "struct":
		return structLiteral(n)

	case "upperAscii", "lowerAscii", "duration", "timeSince", "timestamp", "double", "int", "string":
		if len(n.operands) != unaryOperands {
			return nil, fmt.Errorf("'%s' requires exactly one operand", n.operator)
		}
		return b.conversion(n, n.operands[0], m)

	case "except", "intersect":
		// Consumed by size() (differenceSize) and by the comparisons lists.go rewrites; anywhere
		// else the difference or intersection is a list in a scalar position.
		return nil, fmt.Errorf(
			"'%s' produces a collection rather than a plain value; it translates inside size(), "+
				"compared with an empty list, or (except) compared with a one-element list", n.operator,
		)

	case "filter", "map":
		// Over a literal list both fold element by element. Over a relation neither produces a
		// boolean, so both are held back until the operator that consumes them — size() for
		// filter, hasIntersection() for map — can give them meaning.
		if len(n.operands) == binaryOperands && n.operands[0].isValue() {
			elements, ok := n.operands[0].value.([]any)
			if !ok {
				return nil, fmt.Errorf("'%s' over a literal collection requires a list value", n.operator)
			}
			return b.foldLiteralProjection(n, elements, n.operands[1], m)
		}
		return b.deferredCollection(n, m)
	}

	if _, ok := arithmeticOps[n.operator]; ok {
		return b.arithmetic(n, m)
	}

	if lambdaBinding[n.operator] {
		// A macro can appear in value position when it is the condition of a ternary.
		return b.collectionMacro(n, m, false)
	}

	// Anything else in value position is a predicate embedded in a value slot.
	return b.predicate(n, m, false)
}

func (b *builder) hierarchy(n *node, m Mapper) (value, error) {
	if len(n.operands) == 0 || len(n.operands) > binaryOperands {
		return nil, fmt.Errorf("'hierarchy' requires one or two operands")
	}
	target, err := b.value(n.operands[0], m)
	if err != nil {
		return nil, err
	}
	var delimiter value
	if len(n.operands) == binaryOperands {
		if delimiter, err = b.value(n.operands[1], m); err != nil {
			return nil, err
		}
	}
	return newHierarchy(target, delimiter)
}

// conversion lowers the one-operand functions that convert or reshape a value.
func (b *builder) conversion(n, operand *node, m Mapper) (value, error) {
	switch {
	case n.operator == "string" && castsInt(operand):
		return nil, errors.New("string() over int() is refused: CEL spells an int in decimal and a double with %g, and the store holds both as one number")
	case n.operator == "string" && rendersNumericConstant(operand):
		return nil, fmt.Errorf(
			"string() over a numeric constant cannot be lowered: the plan ships an int and a " +
				"double constant as the same number, which CEL renders differently " +
				"(\"1000000\" and \"1e+06\"), and a SQL CAST of the bound parameter spells " +
				"neither reliably (SQLite says \"1000000.0\")",
		)
	}
	v, err := b.value(operand, m)
	if err != nil {
		return nil, err
	}
	switch n.operator {
	case "upperAscii", "lowerAscii":
		return asciiFold(v, n.operator == "upperAscii")
	case "duration":
		return parseDuration(v)
	case "timeSince":
		return timeSince(operand, v)
	case "timestamp":
		temporal := false
		if operand.isVariable() {
			entry, ok := m.Resolve(operand.variable)
			temporal = ok && entry.ValueType == ValueTimestamp
		}
		return parseTimestamp(v, temporal)
	case "double", "int":
		return numericCast(n, operand, v)
	}
	return castValue(v)
}

func (b *builder) ternaryValue(n *node, m Mapper) (value, error) {
	if len(n.operands) != ternaryOperands {
		return nil, fmt.Errorf("'if' requires exactly three operands")
	}
	cond, err := b.predicate(n.operands[0], m, false)
	if err != nil {
		return nil, err
	}
	thenValue, err := b.value(n.operands[1], m)
	if err != nil {
		return nil, err
	}
	elseValue, err := b.value(n.operands[2], m)
	if err != nil {
		return nil, err
	}

	// A non-finite arm must stay symbolic so the enclosing comparison can fold it; anything else
	// becomes a guarded CASE with no ELSE, so an UNKNOWN condition yields NULL.
	if isSymbolic(thenValue) || isSymbolic(elseValue) {
		return condValue{cond: cond, then: thenValue, els: elseValue}, nil
	}

	thenExpr, err := asExpr(thenValue)
	if err != nil {
		return nil, err
	}
	elseExpr, err := asExpr(elseValue)
	if err != nil {
		return nil, err
	}
	return ternary(cond, thenExpr, elseExpr), nil
}

func isSymbolic(v value) bool {
	switch v.(type) {
	case ieeeConst, condValue:
		return true
	default:
		return false
	}
}

// index lowers `m["key"]` for a map attribute m and a constant string key, as the member
// `m.key` the mapper declares: CEL reads a map member the same way through either spelling, and
// a missing key is the same error. A constant position into a relation declaring Position, bare
// or with a field selected (`get-field`), is a positional read. Every other index is refused: a
// map literal indexed by an attribute has no SQL lookup.
func (b *builder) index(n *node, m Mapper) (value, error) {
	if len(n.operands) != binaryOperands {
		return nil, fmt.Errorf("'%s' requires exactly two operands", n.operator)
	}
	if rel, parent, k, field, ok := positionalRead(n, m); ok {
		return b.positional(rel, parent, k, field)
	}
	container, key := n.operands[0], n.operands[1]
	if n.operator == "index" && container.isVariable() && key.isValue() {
		if k, ok := key.value.(string); ok && k != "" && !strings.Contains(k, ".") {
			return b.resolveVariable(container.variable+"."+k, m)
		}
	}
	return nil, errors.New(
		"index() translates only a constant string key into a map attribute whose member is " +
			"mapped, or a constant position into a list relation declaring Position: a map " +
			"literal indexed by an attribute has no SQL lookup",
	)
}

// size lowers size() over either a relation (a correlated count) or a string column.
func (b *builder) size(n *node, m Mapper) (value, error) {
	if len(n.operands) != unaryOperands {
		return nil, fmt.Errorf("'size' requires exactly one operand")
	}
	operand := n.operands[0]

	if operand.isExpr() && operand.operator == "except" {
		return b.differenceSize(operand, m)
	}
	if operand.isExpr() && operand.operator == "intersect" {
		return b.intersectionSize(operand, m)
	}

	if operand.isVariable() {
		if entry, ok := m.Resolve(operand.variable); ok && entry.Relation != nil {
			// size() counts elements without evaluating them, so a NULL element column still
			// counts and no error guard is needed.
			count := b.relationScope(entry.Relation, b.newAlias(), entry.Qualifier).count(nil)
			// An absent to-one parent counts as UNKNOWN, not 0: `size(chain) == 0` and
			// `size(chain) >= 0` are both TRUE over an empty count and would return every
			// parentless row (#309).
			return b.requireHops(entry.Relation, entry.Qualifier, count), nil
		}
	}

	v, err := b.value(operand, m)
	if err != nil {
		return nil, err
	}
	if deferred, ok := v.(deferredCollection); ok {
		if deferred.isMap {
			return nil, fmt.Errorf("size() over map() is not supported; project with filter() instead")
		}
		// CEL's filter never absorbs an erroring element: a single UNKNOWN body poisons the
		// whole count, so the error guard comes before the count rather than after it.
		return b.requireHops(deferred.rel, deferred.parent, deferred.strictCount(deferred.body, TruthTrue)), nil
	}
	if folded, ok := foldedSize(v); ok {
		return folded, nil
	}
	if col, ok := scalarColumn(v); ok && col.Type == ValueTimestamp {
		return nil, errors.New("size() over a timestamp attribute counts CEL's RFC 3339 string, which the stored instant does not keep")
	}
	e, err := asExpr(v)
	if err != nil {
		return nil, err
	}
	if knownNonString(v) {
		return Lit{V: nil}, nil
	}
	return Call{Name: FuncCharLength, Args: []Expr{e}}, nil
}

// foldedSize is the size of a constant or a list built at translation, which needs no length
// function of the store's.
func foldedSize(v value) (value, bool) {
	switch t := v.(type) {
	case string:
		// Fold a constant so the count is exact rather than dialect-dependent. CEL's size() over
		// a string counts unicode code points, which is not what every dialect's length() does.
		return float64(len([]rune(t))), true
	case []any:
		return float64(len(t)), true
	case countedList:
		return t.size, true
	case listValue:
		// Building the list evaluates every element, so the size is UNKNOWN unless all do.
		return t.whenDefined(Lit{V: float64(len(t.elements))}), true
	}
	return nil, false
}

func (b *builder) arithmetic(n *node, m Mapper) (value, error) {
	if len(n.operands) != binaryOperands {
		return nil, fmt.Errorf("'%s' requires exactly two operands", n.operator)
	}
	lv, err := b.value(n.operands[0], m)
	if err != nil {
		return nil, err
	}
	rv, err := b.value(n.operands[1], m)
	if err != nil {
		return nil, err
	}

	op := arithmeticOps[n.operator]

	if holdsSingle(lv) || holdsSingle(rv) {
		return nil, errSingleArithmetic
	}

	if err := intArithmetic(n, lv, rv); err != nil {
		return nil, err
	}

	if op != OpAdd && (nonNumericOperand(lv) || nonNumericOperand(rv)) {
		return nil, fmt.Errorf("'%s' over a string, boolean or bare timestamp operand is a CEL no-overload error", n.operator)
	}

	if n.operator == "div" {
		return floatDiv(lv, rv)
	}

	if out, ok, err := temporalArith(op, lv, rv); ok {
		// An attribute read bare is the RFC 3339 string CEL holds, and string has no `+` or `-`
		// overload with a duration, so only timestamp() over it may be shifted.
		if err == nil && (n.operands[0].isVariable() || n.operands[1].isVariable()) {
			return nil, errors.New("a duration shifts only a timestamp() value, not a bare attribute, which CEL holds as a string")
		}
		return out, err
	}

	// CEL overloads `+` on strings, and it reaches the wire as the same `add` node as numeric
	// addition. Which overload it is has to be read off the operands, because the plan never
	// says: CEL has no mixed-type `+`, so ONE string operand means the whole expression is a
	// concatenation. Only `add` has the overload — the other four over a string are a CEL
	// no-overload error, which denies, and they keep falling through to the numeric path.
	if op == OpAdd {
		return addValue(lv, rv)
	}

	return numericArith(op, lv, rv)
}

// intTyped reports whether n is a CEL int: size() or int(), or arithmetic or a ternary over one.
func intTyped(n *node) bool {
	if !n.isExpr() {
		return false
	}
	switch n.operator {
	case "size", "int":
		return true
	case "add", "sub", "mult", "div", "mod":
		return len(n.operands) == binaryOperands && (intTyped(n.operands[0]) || intTyped(n.operands[1]))
	case "if":
		return len(n.operands) == ternaryOperands && (intTyped(n.operands[1]) || intTyped(n.operands[2]))
	}
	return false
}

// castsInt reports whether n is int(), or a ternary selecting one. Unlike a size(), its value
// ranges over all of int64.
func castsInt(n *node) bool {
	if !n.isExpr() {
		return false
	}
	if n.operator == "if" && len(n.operands) == ternaryOperands {
		return castsInt(n.operands[1]) || castsInt(n.operands[2])
	}
	return n.operator == "int"
}

// int64Bound is 2^63. CEL's int() raises a range error for a double at or past it on either side.
const int64Bound = 1 << 63

// numericCast lowers double() and int() over a number the mapping declares. Cerbos sends every
// attribute number as a double, so double() converts nothing and int() truncates toward zero.
// Either is an error over a null, which the CAST and the unmatched CASE keep as NULL.
//
// Any other operand is refused. SQL CAST is not a CEL conversion over a string: CEL reads the
// WHOLE string or raises, while CAST reads whatever numeric prefix parses, so `CAST('100%_done' AS
// INTEGER)` is 100 on SQLite and 0 on MySQL (cerbos/query-plan-adapters#311). Nothing in the plan
// says what type an undeclared column holds.
func numericCast(n, operand *node, v value) (value, error) {
	e, plain := v.(Expr)
	if !plain || scalarKind(v) != "number" || holdsSingle(v) || intTyped(operand) {
		return nil, fmt.Errorf(
			"'%s()' cannot be lowered to SQL CAST, only read over a number the mapping declares "+
				"(ValueNumber): CAST reads a numeric prefix where CEL requires the whole string "+
				"and raises otherwise, and rounds where CEL truncates toward zero", n.operator,
		)
	}
	if n.operator == "double" {
		return Cast{X: e, To: CastFloat}, nil
	}
	inRange := and(
		Cmp{Op: OpGt, L: e, R: Lit{V: float64(-int64Bound)}},
		Cmp{Op: OpLt, L: e, R: Lit{V: float64(int64Bound)}},
	)
	return Case{Whens: []When{{Cond: inRange, Then: Call{Name: FuncTrunc, Args: []Expr{e}}}}}, nil
}

func intOrConstant(n *node) bool {
	return n.isValue() || intTyped(n)
}

// intArithmetic refuses the int arithmetic a double cannot stand in for. CEL's int `/` truncates,
// and an int result past int64 is an error, where SQL over doubles rounds on. A size() stays
// below 2^31, so a product with a smaller constant, or a sum with one below 2^53, cannot overflow;
// an int() ranges over all of int64, so no arithmetic over it is safe.
func intArithmetic(n *node, lv, rv value) error {
	const exactSum, exactProduct = 1 << 53, 1 << 31
	left, right := n.operands[0], n.operands[1]
	switch {
	case castsInt(left) || castsInt(right):
		return errors.New("arithmetic over int() is refused: CEL's int arithmetic raises past int64 and divides by truncation, where SQL computes over doubles")
	case !intTyped(left) && !intTyped(right):
		return nil
	case !intOrConstant(left) || !intOrConstant(right):
		return errors.New("arithmetic between an int and an attribute is a CEL no-overload error: Cerbos sends every attribute number as a double")
	case n.operator == "div":
		return errors.New("int division truncates in CEL and is lowered over doubles, which do not")
	}
	limit := float64(exactSum)
	if n.operator == "mult" {
		limit = exactProduct
	}
	for _, v := range []value{lv, rv} {
		if f, ok := asFloat(v); ok && math.Abs(f) > limit {
			return fmt.Errorf("int arithmetic with %v can overflow int64, a CEL error SQL does not raise", f)
		}
	}
	return nil
}

// numericArith lowers the numeric reading of a binary arithmetic operator.
func numericArith(op ArithOp, lv, rv value) (value, error) {
	// A retained ternary (a division that may be non-finite) must keep propagating symbolically
	// through the surrounding arithmetic rather than being lowered to SQL NULL.
	if out, ok, err := arithOverConditional(op, lv, rv); err != nil || ok {
		return out, err
	}

	// Fold constant arithmetic in double precision, matching CEL's number model exactly rather
	// than deferring to the dialect's numeric type.
	lf, lok := asFloat(lv)
	rf, rok := asFloat(rv)
	if lok && rok {
		folded, err := foldArithmetic(op, lf, rf)
		if err != nil {
			return nil, err
		}
		if folded != nil {
			return *folded, nil
		}
	}

	if op == OpMod && (isAttribute(lv) || isAttribute(rv)) {
		return nil, errors.New(
			"modulus over an attribute is a CEL no-overload error: Cerbos sends every attribute " +
				"number as a double and CEL's % is integer-only, so the PDP denies every row",
		)
	}

	if op == OpMod {
		var err error
		if lv, rv, err = modOperands(lv, rv); err != nil {
			return nil, err
		}
	}

	lExpr, err := asExpr(lv)
	if err != nil {
		return nil, err
	}
	rExpr, err := asExpr(rv)
	if err != nil {
		return nil, err
	}
	return Arith{Op: op, L: lExpr, R: rExpr}, nil
}

// modOperands binds both operands of `%` as integers. A zero divisor is a CEL error, so a computed
// one yields NULL on zero rather than aborting the query.
func modOperands(lv, rv value) (value, value, error) {
	_, constantDivisor := asFloat(rv)
	lv, err := integralOperand(lv)
	if err != nil {
		return nil, nil, err
	}
	if rv, err = integralOperand(rv); err != nil {
		return nil, nil, err
	}
	if rv == int64(0) {
		return nil, nil, errors.New("modulus by zero is a CEL error")
	}
	if constantDivisor {
		return lv, rv, nil
	}
	divisor, err := asExpr(rv)
	if err != nil {
		return nil, nil, err
	}
	return lv, Call{Name: FuncNullIf, Args: []Expr{divisor, Lit{V: int64(0)}}}, nil
}

// integralOperand binds a constant operand of `%` as an integer, which CEL's % requires.
func integralOperand(v value) (value, error) {
	f, ok := asFloat(v)
	if !ok {
		return v, nil
	}
	if f != math.Trunc(f) || math.Abs(f) > 1<<53 {
		return nil, fmt.Errorf("modulus requires an integer operand, got %v", f)
	}
	return int64(f), nil
}

// isAttribute reports whether an operand is an attribute read straight from storage — a column or a
// scalar read through a to-one hop — as opposed to a computed value such as size().
func isAttribute(v value) bool {
	switch t := v.(type) {
	case Column, positionalElement:
		return true
	case Subquery:
		return t.Kind == SubqueryScalar
	}
	return false
}

// foldArithmetic evaluates a binary operation over two constants, returning nil when the operator
// has no constant folding of its own (division stays symbolic so its IEEE cases survive).
func foldArithmetic(op ArithOp, l, r float64) (*float64, error) {
	var out float64
	switch op {
	case OpAdd:
		out = l + r
	case OpSub:
		out = l - r
	case OpMult:
		out = l * r
	case OpMod:
		// CEL's % is integer-only. Truncating a fractional operand here would be a silent
		// semantic change, and truncating a divisor in (-1, 1) to zero would panic outright, so
		// anything non-integral is rejected.
		if l != math.Trunc(l) || r != math.Trunc(r) {
			return nil, fmt.Errorf("modulus requires integer operands, got %v %% %v", l, r)
		}
		if r == 0 {
			return nil, fmt.Errorf("modulus by zero in query plan")
		}
		out = float64(int64(l) % int64(r))
	case OpDiv:
		// Routed to floatDiv above so the IEEE cases stay symbolic; named so a new operator
		// cannot silently fall through.
		return nil, nil
	}
	return &out, nil
}

// isStringOperand reports whether a translated operand is known to be a string: a string literal
// from the plan, or a column the caller declared ValueString.
func isStringOperand(v value) bool {
	if _, ok := v.(string); ok {
		return true
	}
	c, ok := scalarColumn(v)
	return ok && c.Type.IsString()
}

// scalarColumn returns the column v reads, directly or projected by a to-one hop.
func scalarColumn(v value) (Column, bool) {
	switch t := v.(type) {
	case Column:
		return t, true
	case Subquery:
		if c, ok := t.Select.(Column); ok && t.Kind == SubqueryScalar {
			return c, true
		}
	}
	return Column{}, false
}

// nonNumericOperand reports whether an operand is known to be a string, a boolean or a bare
// timestamp attribute, none of which CEL's arithmetic accepts.
func nonNumericOperand(v value) bool {
	switch v.(type) {
	case string, bool:
		return true
	}
	c, ok := scalarColumn(v)
	return ok && c.Type != ValueDefault && c.Type != ValueNumber && c.Type != ValueFloat
}

// nonStringOperand reports whether an operand is known not to be a string.
func nonStringOperand(v value) bool {
	switch v.(type) {
	case float64, int64, bool:
		return true
	}
	c, ok := scalarColumn(v)
	return ok && c.Type != ValueDefault && !c.Type.IsString()
}

// isUntypedColumn reports whether an operand is a column the caller declared no type for.
// Two of them on one `+` is the only shape whose overload cannot be resolved.
func isUntypedColumn(v value) bool {
	c, ok := scalarColumn(v)
	return ok && !c.Type.IsString() && c.Type != ValueBool
}

// addValue lowers CEL's `+`, choosing between numeric addition and string concatenation.
//
// One operand of a known type settles it, because CEL has no mixed-type `+`: a string literal or a
// column declared ValueString makes the whole expression a concatenation. Everything else keeps the
// numeric reading it has always had — including the retained ternaries and divisions that arrive as
// non-constant values — EXCEPT the one shape that reveals nothing at all, two undeclared columns.
//
// That shape fails closed. Guessing numeric is what this module used to do, and it is wrong in the
// dangerous direction: `text + text` is a hard error on PostgreSQL, 0 on SQLite, and 0 on MySQL,
// where comparing that 0 against a string constant coerces the CONSTANT to 0 as well and matches
// every row whose columns are non-NULL (cerbos/query-plan-adapters#391).
//
// There is no ValueNumber to pair with ValueString: nothing would reach it. Every numeric `add` the
// planner emits carries a constant operand — that is what makes it arithmetic rather than
// concatenation — so a declaration for the both-columns numeric case would be a constant no
// translation reads, the same reason there is no CastInt (#319). A corpus action that reaches it is
// what should introduce it.
func addValue(lv, rv value) (value, error) {
	// Concatenating two list literals folds to one literal.
	if l, ok := lv.([]any); ok {
		if r, ok := rv.([]any); ok {
			return append(slices.Clone(l), r...), nil
		}
	}

	if isStringOperand(lv) || isStringOperand(rv) {
		if nonStringOperand(lv) || nonStringOperand(rv) {
			return nil, errors.New("`+` between a string and a non-string operand is a CEL no-overload error")
		}
		l, err := asExpr(lv)
		if err != nil {
			return nil, err
		}
		r, err := asExpr(rv)
		if err != nil {
			return nil, err
		}
		return Concat{L: l, R: r}, nil
	}

	if nonNumericOperand(lv) || nonNumericOperand(rv) {
		return nil, errors.New("`+` over a boolean or bare timestamp operand is a CEL no-overload error")
	}

	if isUntypedColumn(lv) && isUntypedColumn(rv) {
		return nil, errors.New(
			"cannot tell numeric addition from string concatenation in `+` between two columns: " +
				"CEL overloads `+` on strings and the query plan carries no operand types, so " +
				"declare the string column's ValueType as ValueString",
		)
	}

	return numericArith(OpAdd, lv, rv)
}

// rendersNumericConstant reports whether string() over n could render a numeric constant: n is
// one, or is a ternary with one in a branch. The plan does not say whether the policy wrote an int
// or a double, and CEL spells the two differently.
func rendersNumericConstant(n *node) bool {
	if n.isValue() {
		_, number := n.value.(float64)
		return number
	}
	if !n.isExpr() || n.operator != "if" || len(n.operands) != ternaryOperands {
		return false
	}
	return rendersNumericConstant(n.operands[1]) || rendersNumericConstant(n.operands[2])
}

// castValue lowers CEL's string() conversion. int() and double() are rejected before they reach
// here — SQL CAST does not reproduce their semantics (#311) — so string() is the only survivor.
//
// A text operand is cast as it stands. A column declared ValueNumber is not: CEL spells a double
// with Go's %g, which no engine's CAST prints, so it is held as numberText for the comparison that
// consumes it. A constant or undeclared operand is cast as it stands. A BOOLEAN operand cannot be —
// SQLite and MySQL have no boolean type and store 1/0, so `CAST(a_bool AS TEXT)` is '1' where CEL
// and PostgreSQL say 'true' (#376) — so boolOperand picks out every operand known to be boolean and
// it is spelled through boolText before it is cast.
func castValue(v value) (value, error) {
	if holdsSingle(v) {
		return nil, errSingleArithmetic
	}
	if c, ok := scalarColumn(v); ok && c.Type == ValueDefault {
		return nil, errors.New("string() over a column with no declared ValueType: CEL spells a number as %g, which no CAST prints, so declare the column's type")
	}
	e, err := asExpr(v)
	if err != nil {
		return nil, err
	}
	if _, constant := v.(float64); !constant && scalarKind(v) == "number" {
		return numberText{x: e}, nil
	}
	if boolOperand(e) {
		e = boolText(e)
	}
	return Cast{X: e, To: CastText}, nil
}

// boolOperand reports whether string()'s operand is known to be boolean. That is three shapes:
//
//   - a column declared ValueBool;
//   - a column declared ValueBool and read through a to-one hop, which is a scalar subquery
//     projecting it (cast/string/negated-from-boolean-through-relation);
//   - a predicate node, the lowering of a boolean-valued expression such as
//     `string(R.attr.n > 3)` (cast/string/negated-from-boolean-expression);
//   - a Case whose every arm is one of these or a boolean constant, the lowering of a ternary
//     with boolean arms such as `string(R.attr.n > 3 ? R.attr.flag : false)`
//     (cast/string/negated-from-boolean-ternary). A Case with no ELSE is still boolean: its
//     missing ELSE is SQL NULL, which boolText keeps NULL (#538).
//
// Nothing in the plan names an attribute's type, so an undeclared column is not known to be
// boolean, through a hop or not, and keeps the plain CAST: declaring ValueBool is what tells the
// adapter a column holds a boolean (#470).
func boolOperand(e Expr) bool {
	switch t := e.(type) {
	case Column:
		return t.Type == ValueBool
	case Subquery:
		if t.Kind == SubqueryExists {
			return true
		}
		c, ok := t.Select.(Column)
		return t.Kind == SubqueryScalar && ok && c.Type == ValueBool
	case Case:
		for _, w := range t.Whens {
			if !boolArm(w.Then) {
				return false
			}
		}
		return t.Else == nil || boolArm(t.Else)
	case Fold:
		return boolArm(t.Result)
	case Cmp, Logic, Not, IsNull, TruthTest, Like, NotDistinct, InList, BoolConst:
		return true
	}
	return false
}

// boolArm reports whether one arm of a Case is boolean-valued: a boolOperand, or a boolean
// constant such as the `false` of `n > 3 ? flag : false`, which reaches the Case as a literal.
func boolArm(e Expr) bool {
	if l, ok := e.(Lit); ok {
		_, isBool := l.V.(bool)
		return isBool
	}
	return boolOperand(e)
}

// boolText spells a boolean operand the way CEL's string() does:
//
//	CASE WHEN x IS NULL THEN NULL WHEN x THEN 'true' ELSE 'false' END
//
// A boolean column, a scalar subquery projecting one, and a predicate are all read as a condition
// by SQLite, MySQL and PostgreSQL alike — it is how a bare boolean conjunct already renders — so
// this one tree gives CEL's two words on every engine, where a CAST gives them on one
// (cerbos/query-plan-adapters#418, #470).
//
// The IS NULL arm is load-bearing. A NULL operand is a missing attribute, an absent hop or a null
// value, and CEL has no string() for any of them: it raises, and the PDP denies. `WHEN x` is
// UNKNOWN for a NULL operand, so without the arm the CASE would fall through to its ELSE and say
// 'false', and `string(x) != "true"` would return a row the PDP denies. With it the result is
// NULL, and the row stays out under both polarities.
//
// castValue still casts the result to text, so the renderer treats it exactly as it treats any
// other string(). On MySQL that cast is what gives the two words a byte-exact collation. A bare
// CASE compares in the connection's collation, which ignores case and trailing spaces by default:
// `string(x) == "TRUE"` and `== "true "` would both match a true row CEL rejects. The corpus case
// cast/string/from-boolean-case-changed-literal fails on MySQL without it.
func boolText(x Expr) Expr {
	// The same three answers with x spelled once, where spelling it twice would compound.
	if heavy(x) {
		return ternary(x, Lit{V: "true"}, Lit{V: "false"})
	}
	return Case{
		Whens: []When{
			{Cond: IsNull{X: x}, Then: Lit{V: nil}},
			{Cond: x, Then: Lit{V: "true"}},
		},
		Else: Lit{V: "false"},
	}
}

// resolveVariable maps a plan reference onto storage. A relation reached in a value position has
// no scalar meaning on its own, so it fails closed rather than degrading into a join.
func (b *builder) resolveVariable(reference string, m Mapper) (value, error) {
	entry, ok := m.Resolve(reference)
	if !ok {
		return nil, fmt.Errorf("attribute does not exist in the attribute column map: %s", reference)
	}
	if entry.Relation != nil {
		return nil, fmt.Errorf(
			"attribute %q maps to a collection and cannot be used as a scalar value", reference,
		)
	}
	if entry.ScalarRelation != nil && entry.Column == "" {
		return nil, fmt.Errorf(
			"attribute %q is a to-one relation, one joined row, but is used as a value: a CEL "+
				"map's keys are the row's present columns (`\"k\" in m` tests them), and SQL has "+
				"no form for the set of a row's present columns",
			reference,
		)
	}
	if entry.ScalarRelation != nil {
		return b.scalarThroughHop(entry), nil
	}
	return Column{
		Qualifier:    entry.Qualifier,
		Name:         entry.Column,
		ExplicitNull: entry.NullConvention == NullConventionExplicit,
		Type:         entry.ValueType,
		NotNull:      entry.NotNull,
	}, nil
}

// scalarThroughHop reads one column of a to-ONE relation as a correlated scalar subquery.
//
// No hop guard is wrapped around it, unlike the collection chains: a subquery with no correlated
// row IS NULL, which is already CEL's missing-path error, and NULL propagates through every
// comparison and negation built on top of it. The guard the collection macros need exists because
// EXISTS is two-valued and collapses "absent parent" onto "no matching child"; a scalar projection
// never makes that collapse.
func (b *builder) scalarThroughHop(entry Entry) Expr {
	alias := b.newAlias()
	s := b.relationScope(entry.ScalarRelation, alias, entry.Qualifier)
	return Subquery{
		Kind:      SubqueryScalar,
		From:      s.from,
		Correlate: s.correlate,
		Select: Column{
			Qualifier:    alias,
			Name:         entry.Column,
			ExplicitNull: entry.NullConvention == NullConventionExplicit,
			Type:         entry.ValueType,
		},
	}
}

// lambdaParts destructures the planner's `lambda(body, variable)` operand.
func lambdaParts(operand *node, operator string) (*node, string, error) {
	if !operand.isExpr() || operand.operator != "lambda" {
		return nil, "", fmt.Errorf("second operand of %s must be a lambda expression", operator)
	}
	if len(operand.operands) != binaryOperands {
		return nil, "", fmt.Errorf(
			"%s supports single-variable lambdas only: the two-variable form binds a list index or a "+
				"map key, and a related table has neither a row order nor keys", operator,
		)
	}
	body, variable := operand.operands[0], operand.operands[1]
	if !variable.isVariable() || variable.variable == "" {
		return nil, "", fmt.Errorf("lambda variable must have a name")
	}
	return body, variable.variable, nil
}

// substituteLambdaVariable replaces a lambda iteration variable with a concrete element.
//
// A bare reference to the variable becomes the element; `variable.path.to.field` drills into the
// element and fails closed when the path is missing. A nested macro whose lambda rebinds the same
// name shadows the outer variable, so substitution only descends into its collection operand.
func substituteLambdaVariable(n *node, variable string, element any) (*node, error) {
	switch {
	case n.isValue():
		return n, nil

	case n.isVariable():
		if n.variable == variable {
			return valueNode(element), nil
		}
		if rest, ok := strings.CutPrefix(n.variable, variable+"."); ok && rest != "" {
			current := element
			for _, segment := range strings.Split(rest, ".") {
				obj, ok := current.(map[string]any)
				if !ok {
					return nil, fmt.Errorf(
						"cannot resolve %q: collection element has no field %q", n.variable, segment,
					)
				}
				next, ok := obj[segment]
				if !ok {
					return nil, fmt.Errorf(
						"cannot resolve %q: collection element has no field %q", n.variable, segment,
					)
				}
				current = next
			}
			return valueNode(current), nil
		}
		return n, nil
	}

	if rebindsVariable(n, variable) {
		// The nested lambda rebinds our variable, so it shadows the outer binding and only its
		// collection operand may be substituted.
		collection, err := substituteLambdaVariable(n.operands[0], variable, element)
		if err != nil {
			return nil, err
		}
		return &node{kind: nodeExpression, operator: n.operator, operands: []*node{collection, n.operands[1]}}, nil
	}

	out := &node{kind: nodeExpression, operator: n.operator, operands: make([]*node, 0, len(n.operands))}
	for _, child := range n.operands {
		substituted, err := substituteLambdaVariable(child, variable, element)
		if err != nil {
			return nil, err
		}
		out.operands = append(out.operands, substituted)
	}
	return out, nil
}

// assertNoNullOperands rejects every null literal operand under the omitted representation, except
// the one shape omittedNullComparison renders.
//
// The scan matches on the OPERAND, never on an allowlist of operators: a null constant reaches a
// NULL-selecting predicate through more shapes than the obvious eq/ne/in — hasIntersection carries
// one in its value list too — and any operator added later would silently escape a hand-maintained
// list.
//
// The rejection is deliberately wider than the over-granting shapes. `ne(x, null)` on its own is
// aligned, but a leaf cannot tell whether an enclosing `not` will flip IS NOT NULL back into a
// NULL-selecting predicate, so rejecting every null operand is what stays correct under any
// nesting. The exception is a bare null compared with eq/ne against an attribute that itself
// declares NullConventionOmitted: omittedNullComparison renders that as UNKNOWN for a NULL column,
// which no enclosing `not` can flip.
func assertNoNullOperands(n *node, m Mapper, fallback NullRepresentation) error {
	if n.isValue() {
		if carriesNull(n.value) && fallback == NullOmitted {
			return errNullOperandUnderOmitted()
		}
		return nil
	}
	// A comparison between a mapped attribute and a literal is decided by that attribute's own
	// declaration, which is what lets one call carry both conventions. Confined to that shape: a
	// null buried in a macro over a literal list reaches a comparison long after this scan, and
	// nothing here can say which column it will land against, so those keep using the fallback.
	if variable, literal, ok := comparedAttributeAndLiteral(n); ok {
		if entry, found := m.Resolve(variable); found && entry.NullConvention != NullConventionUnset {
			rendersUnknown := literal.value == nil && (n.operator == "eq" || n.operator == "ne")
			if carriesNull(literal.value) && entry.NullConvention == NullConventionOmitted && !rendersUnknown {
				return errNullOperandUnderOmitted()
			}
			return nil
		}
	}
	for _, child := range n.operands {
		if err := assertNoNullOperands(child, m, fallback); err != nil {
			return err
		}
	}
	return nil
}

// omittedNullOperand reports whether a column-first comparison is `x == null` or `x != null` over
// an attribute declaring NullConventionOmitted: the shape assertNoNullOperands lets through for
// omittedNullComparison to render.
func omittedNullOperand(op CmpOp, left, right *node, m Mapper) bool {
	if (op != OpEq && op != OpNe) || !left.isVariable() || !right.isValue() || right.value != nil {
		return false
	}
	entry, ok := m.Resolve(left.variable)
	return ok && entry.NullConvention == NullConventionOmitted
}

func errNullOperandUnderOmitted() error {
	return fmt.Errorf(
		"cannot translate a null operand under NullOmitted: a NULL column sends no " +
			"attribute, so Cerbos evaluates the comparison as a missing-attribute error " +
			"(deny) while a NULL-selecting filter would return those rows. Send NULL " +
			"columns as explicit nulls and declare NullExplicit (the default is NullOmitted), or " +
			"keep this shape out of the policy",
	)
}

// comparedAttributeAndLiteral destructures a binary comparison between a plan variable and a
// literal, in either operand order.
func comparedAttributeAndLiteral(n *node) (string, *node, bool) {
	if !n.isExpr() || len(n.operands) != binaryOperands {
		return "", nil, false
	}
	if _, ok := comparisonOps[n.operator]; !ok && n.operator != "in" {
		return "", nil, false
	}
	left, right := n.operands[0], n.operands[1]
	variable, literal := left, right
	if right.isVariable() {
		variable, literal = right, left
	}
	if !variable.isVariable() || !literal.isValue() {
		return "", nil, false
	}
	return variable.variable, literal, true
}

// carriesNull reports whether a literal contains a null anywhere inside it.
//
// The recursion is load-bearing: a macro over a literal list of objects has its lambda body
// substituted with each element's fields, so a null nested in `[{"v": null}]` reaches a comparison
// as a bare null operand long after this scan has run.
func carriesNull(v any) bool {
	switch t := v.(type) {
	case nil:
		return true
	case []any:
		for _, item := range t {
			if carriesNull(item) {
				return true
			}
		}
	case map[string]any:
		for _, item := range t {
			if carriesNull(item) {
				return true
			}
		}
	}
	return false
}

// negatedExpr lifts a resolved operand in boolean position, under the polarity.
func negatedExpr(v value, negated bool) (Expr, error) {
	e, err := asExpr(v)
	if err != nil {
		return nil, err
	}
	return negate(e, negated), nil
}

func negate(e Expr, negated bool) Expr {
	if !negated {
		return e
	}
	if c, ok := e.(BoolConst); ok {
		return BoolConst{V: !c.V}
	}
	return Not{X: e}
}

// relationFor reports the relation a node's variable maps to, if it maps to one at all.
func relationFor(m Mapper, n *node) (rel *Relation, parent string, ok bool) {
	if !n.isVariable() {
		return nil, "", false
	}
	entry, found := m.Resolve(n.variable)
	if !found || entry.Relation == nil {
		return nil, "", false
	}
	return entry.Relation, entry.Qualifier, true
}

// rebindsVariable reports whether n is a collection macro whose lambda binds the same iteration
// variable name, shadowing an enclosing binding of it.
func rebindsVariable(n *node, variable string) bool {
	if !lambdaBinding[n.operator] || len(n.operands) != binaryOperands {
		return false
	}
	nested := n.operands[1]
	if !nested.isExpr() || nested.operator != "lambda" || len(nested.operands) != binaryOperands {
		return false
	}
	v := nested.operands[1]
	return v.isVariable() && v.variable == variable
}
