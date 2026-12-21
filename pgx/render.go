// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

package cerbospgx

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/cerbos/query-plan-adapters/pgx/internal/queryplan"
)

// errNULLiteral refuses a string constant holding a NUL: PostgreSQL text cannot hold one, so the
// bound parameter fails the whole query.
var errNULLiteral = errors.New("a string constant holding a NUL cannot be sent to PostgreSQL")

// errUndeclaredString refuses string() over a column that declares no ValueType: a text CAST
// spells a number as PostgreSQL does ("2147483647"), not as CEL does ("2.147483647e+09").
var errUndeclaredString = errors.New(
	"string() over an attribute that declares no ValueType cannot match CEL's spelling; declare its ValueType",
)

// errUntypedOrdering refuses an ordering between two attributes neither of which declares a
// ValueType: PostgreSQL orders them under the columns' own collation, and a linguistic one does
// not order by code point.
var errUntypedOrdering = errors.New(
	"an ordering between two attributes follows the columns' collation unless one declares a " +
		"ValueType; declare a string column's ValueType as ValueString",
)

// renderer walks the abstract expression tree and emits PostgreSQL text with `$n` placeholders.
// Every value that came from the plan is bound as a parameter — no plan data is ever interpolated
// into the SQL text, so a policy constant cannot become SQL syntax.
type renderer struct {
	sb       strings.Builder
	segments []string
	args     []any
}

// fragment is rendered SQL split at its placeholders, so it can be numbered from any offset without
// rewriting finished SQL: a regex over the text would also match a `$1` inside a quoted identifier.
type fragment struct {
	segments []string
	args     []any
}

func render(e queryplan.Expr) (fragment, error) {
	r := &renderer{}
	if err := r.write(e); err != nil {
		return fragment{}, err
	}
	return fragment{segments: append(r.segments, r.sb.String()), args: r.args}, nil
}

func (f fragment) number(offset int) string {
	var sb strings.Builder
	for i, s := range f.segments {
		if i > 0 {
			sb.WriteString("$")
			sb.WriteString(strconv.Itoa(offset + i))
		}
		sb.WriteString(s)
	}
	return sb.String()
}

func (r *renderer) bind(v any) {
	r.bindAs(v, pgTypeSuffix(v))
}

func (r *renderer) bindAs(v any, suffix string) {
	r.args = append(r.args, v)
	r.segments = append(r.segments, r.sb.String())
	r.sb.Reset()
	r.sb.WriteString(suffix)
}

// pgTypeSuffix pins the SQL type of a bound parameter.
//
// PostgreSQL infers an untyped `$n` from the context it appears in, and in an expression such as
// `CAST(col AS double precision) / $1` there is nothing to infer from — it falls back to text and
// the query dies with "operator does not exist: double precision / text". Since CEL numbers are
// doubles and the plan is the only thing that knows a literal's type, every parameter states its
// own type rather than relying on inference.
func pgTypeSuffix(v any) string {
	switch v.(type) {
	case bool:
		return "::boolean"
	case float32, float64:
		return "::double precision"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "::bigint"
	case time.Time:
		return "::timestamptz"
	case string:
		return "::text"
	default:
		return ""
	}
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// str writes SQL text verbatim. Only renderer-owned syntax and quoted identifiers go through it;
// plan values go through bind.
func (r *renderer) str(parts ...string) {
	for _, p := range parts {
		r.sb.WriteString(p)
	}
}

// paren writes body inside a pair of parentheses.
func (r *renderer) paren(body func() error) error {
	r.str("(")
	if err := body(); err != nil {
		return err
	}
	r.str(")")
	return nil
}

// list writes each expression in turn, separated by sep.
func (r *renderer) list(xs []queryplan.Expr, sep string) error {
	for i, x := range xs {
		if i > 0 {
			r.str(sep)
		}
		if err := r.write(x); err != nil {
			return err
		}
	}
	return nil
}

func (r *renderer) writeColumn(c queryplan.Column) {
	switch c.Type {
	case queryplan.ValueUUID, queryplan.ValueEnum:
		r.writeColumnName(c)
		r.str("::text")
	case queryplan.ValueChar:
		// A cast to text drops char(n)'s padding; the output function keeps it, as the driver does.
		r.str("textin(bpcharout(")
		r.writeColumnName(c)
		r.str("))")
	case queryplan.ValueDate:
		r.str("to_char(")
		r.writeColumnName(c)
		r.str(", 'YYYY-MM-DD')")
	default:
		r.writeColumnName(c)
	}
}

func (r *renderer) writeColumnName(c queryplan.Column) {
	if c.Qualifier != "" {
		r.str(quoteIdent(c.Qualifier), ".")
	}
	r.str(quoteIdent(c.Name))
}

var canonicalUUID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// nativeOperand returns the PostgreSQL type a string constant can be compared with column c as,
// so the comparison reads the column itself and can use its index. It does so only where the
// constant is the column type's own text spelling, so the answer is the text comparison's.
func nativeOperand(c, v queryplan.Expr) (queryplan.Column, string, bool) {
	col, ok := c.(queryplan.Column)
	if !ok {
		return queryplan.Column{}, "", false
	}
	lit, ok := v.(queryplan.Lit)
	if !ok {
		return queryplan.Column{}, "", false
	}
	s, ok := lit.V.(string)
	if !ok {
		return queryplan.Column{}, "", false
	}
	switch col.Type {
	case queryplan.ValueUUID:
		if canonicalUUID.MatchString(s) {
			return col, "::uuid", true
		}
	case queryplan.ValueDate:
		if d, err := time.Parse(time.DateOnly, s); err == nil && d.Format(time.DateOnly) == s && d.Year() >= 1 {
			return col, "::date", true
		}
	default:
	}
	return queryplan.Column{}, "", false
}

// writeNativeEquality writes an equality or membership test against the column's own type when
// every constant is that type's text spelling, reporting false when it does not apply.
func (r *renderer) writeNativeEquality(op string, x queryplan.Expr, vs []queryplan.Expr) (bool, error) {
	var col queryplan.Column
	suffix := ""
	constants := make([]any, 0, len(vs))
	for _, v := range vs {
		c, s, ok := nativeOperand(x, v)
		if !ok {
			return false, nil
		}
		col, suffix = c, s
		if lit, ok := v.(queryplan.Lit); ok {
			constants = append(constants, lit.V)
		}
	}
	return true, r.paren(func() error {
		r.writeColumnName(col)
		r.str(" ", op, " ")
		if op == "IN" {
			r.str("(")
		}
		for i, v := range constants {
			if i > 0 {
				r.str(", ")
			}
			r.bindAs(v, suffix)
		}
		if op == "IN" {
			r.str(")")
		}
		return nil
	})
}

// write emits one expression node. A single type switch over the tree is clearer here than
// dispatching through a visitor, and each arm is only a few lines.
//
//nolint:gocyclo // See above: the switch is wide but flat.
func (r *renderer) write(e queryplan.Expr) error {
	switch t := e.(type) {
	case queryplan.Column:
		r.writeColumn(t)
		return nil

	case queryplan.Lit:
		if t.V == nil {
			r.str("NULL")
			return nil
		}
		if s, ok := t.V.(string); ok && strings.ContainsRune(s, 0) {
			return errNULLiteral
		}
		r.bind(t.V)
		return nil

	case queryplan.BoolConst:
		if t.V {
			r.str("TRUE")
		} else {
			r.str("FALSE")
		}
		return nil

	case queryplan.Cmp:
		if t.Untyped && t.Op != queryplan.OpEq && t.Op != queryplan.OpNe {
			return errUntypedOrdering
		}
		t = queryplan.OnMicrosecondGrid(t)
		op, err := symbol(cmpSymbols, "comparison", t.Op)
		if err != nil {
			return err
		}
		if t.Op == queryplan.OpEq || t.Op == queryplan.OpNe {
			l, r2 := t.L, t.R
			if _, ok := l.(queryplan.Lit); ok {
				l, r2 = r2, l
			}
			if done, err := r.writeNativeEquality(op, l, []queryplan.Expr{r2}); done || err != nil {
				return err
			}
		}
		if t.Op != queryplan.OpEq && t.Op != queryplan.OpNe && (isText(t.L) || isText(t.R)) {
			return r.paren(func() error {
				if err := r.writeCollated(t.L); err != nil {
					return err
				}
				r.str(" ", op, " ")
				return r.writeCollated(t.R)
			})
		}
		return r.writeBinary(op, t.L, t.R)

	case queryplan.Arith:
		op, err := symbol(arithSymbols, "arithmetic", t.Op)
		if err != nil {
			return err
		}
		return r.writeBinary(op, t.L, t.R)

	case queryplan.Concat:
		// PostgreSQL spells string concatenation `||`, which propagates NULL — so a row whose
		// operand is a missing attribute stays excluded under either polarity, matching CEL's
		// error. `+` would be a hard `operator does not exist: text + text` here rather than a
		// silently wrong filter, but the corpus only proves that once the node exists.
		return r.writeBinary("||", t.L, t.R)

	case queryplan.Logic:
		sep := " OR "
		if t.And {
			sep = " AND "
		}
		return r.paren(func() error { return r.list(t.Xs, sep) })

	case queryplan.Not:
		return r.paren(func() error {
			r.str("NOT ")
			return r.write(t.X)
		})

	case queryplan.IsNull:
		test := " IS NULL"
		if t.Negate {
			test = " IS NOT NULL"
		}
		return r.writePostfix(t.X, test)

	case queryplan.TruthTest:
		test, ok := truthTests[t.Want]
		if !ok {
			return fmt.Errorf("cannot render truth value %d", t.Want)
		}
		return r.writePostfix(t.X, test)

	case queryplan.Like:
		return r.paren(func() error {
			if err := r.write(t.Receiver); err != nil {
				return err
			}
			r.str(" LIKE ")
			if err := r.write(t.Pattern); err != nil {
				return err
			}
			// The escape character is bound rather than inlined so that neither
			// standard_conforming_strings nor backslash_quote can change its meaning.
			r.str(" ESCAPE ")
			r.bind(`\`)
			return nil
		})

	case queryplan.NotDistinct:
		return r.writeBinary("IS NOT DISTINCT FROM", t.L, t.R)

	case queryplan.InList:
		if len(t.Vs) > 0 {
			if done, err := r.writeNativeEquality("IN", t.X, t.Vs); done || err != nil {
				return err
			}
		}
		return r.paren(func() error {
			if err := r.write(t.X); err != nil {
				return err
			}
			r.str(" IN ")
			return r.paren(func() error { return r.list(t.Vs, ", ") })
		})

	case queryplan.Case:
		return r.writeCase(t)

	case queryplan.Call:
		return r.writeCall(t)

	case queryplan.Cast:
		return r.writeCast(t)

	case queryplan.Subquery:
		return r.writeSubquery(t)

	default:
		return fmt.Errorf("cannot render expression of type %T", e)
	}
}

// truthTests spells each TruthTest state. PostgreSQL has the three-valued tests natively.
var truthTests = map[queryplan.TruthValue]string{
	queryplan.TruthTrue:    " IS TRUE",
	queryplan.TruthFalse:   " IS FALSE",
	queryplan.TruthUnknown: " IS NULL",
}

func (r *renderer) writeBinary(symbol string, left, right queryplan.Expr) error {
	return r.paren(func() error {
		if err := r.write(left); err != nil {
			return err
		}
		r.str(" ", symbol, " ")
		return r.write(right)
	})
}

// isText reports whether e is known to be a string. PostgreSQL equality is exact under any
// deterministic collation, but a linguistic one does not order strings by code point, as CEL does,
// so an ordering over a string is read under "C".
func isText(e queryplan.Expr) bool {
	switch t := e.(type) {
	case queryplan.Lit:
		_, ok := t.V.(string)
		return ok
	case queryplan.Column:
		return t.Type.IsString()
	case queryplan.Concat:
		return true
	case queryplan.Subquery:
		return t.Kind == queryplan.SubqueryScalar && isText(t.Select)
	case queryplan.Cast:
		return t.To == queryplan.CastText
	case queryplan.Call:
		return t.Name == queryplan.FuncConcat || t.Name == queryplan.FuncReplace
	}
	return false
}

func (r *renderer) writeCollated(e queryplan.Expr) error {
	if !isText(e) {
		return r.write(e)
	}
	return r.paren(func() error {
		if err := r.write(e); err != nil {
			return err
		}
		r.str(` COLLATE "C"`)
		return nil
	})
}

// writePostfix writes `(x<test>)`, for the IS [NOT] NULL / TRUE / FALSE family.
func (r *renderer) writePostfix(x queryplan.Expr, test string) error {
	return r.paren(func() error {
		if err := r.write(x); err != nil {
			return err
		}
		r.str(test)
		return nil
	})
}

func (r *renderer) writeCase(c queryplan.Case) error {
	return r.paren(func() error {
		r.str("CASE")
		for _, w := range c.Whens {
			r.str(" WHEN ")
			if err := r.write(w.Cond); err != nil {
				return err
			}
			r.str(" THEN ")
			if err := r.write(w.Then); err != nil {
				return err
			}
		}
		if c.Else != nil {
			r.str(" ELSE ")
			if err := r.write(c.Else); err != nil {
				return err
			}
		}
		r.str(" END")
		return nil
	})
}

// writeCast lowers a CEL type conversion.
//
// Only the two casts the translator emits have a spelling; see the CastType constants for why there
// is no integer target. A target this does not know is an error rather than a nearest guess: an
// unspelled cast that fell through to a float would compare against a value the policy never named,
// which is the class of quiet over-grant this adapter refuses on principle.
func undeclared(e queryplan.Expr) bool {
	switch t := e.(type) {
	case queryplan.Column:
		return t.Type == queryplan.ValueDefault
	case queryplan.Subquery:
		return t.Kind == queryplan.SubqueryScalar && undeclared(t.Select)
	}
	return false
}

func (r *renderer) writeCast(c queryplan.Cast) error {
	var target string
	switch c.To {
	case queryplan.CastText:
		if undeclared(c.X) {
			return errUndeclaredString
		}
		target = "text"
	case queryplan.CastFloat:
		target = "double precision"
	default:
		return fmt.Errorf("cannot render cast to %q", c.To)
	}

	r.str("CAST")
	return r.paren(func() error {
		if err := r.write(c.X); err != nil {
			return err
		}
		r.str(" AS ", target)
		return nil
	})
}

func (r *renderer) writeCall(c queryplan.Call) error {
	// `concat` is spelled with `||` rather than the concat() function on purpose: concat()
	// treats NULL as an empty string, which would turn a missing attribute into a match. `||`
	// propagates NULL, keeping the row excluded.
	if c.Name == queryplan.FuncConcat {
		return r.paren(func() error { return r.list(c.Args, " || ") })
	}

	name := functionNames[c.Name]
	if name == "" {
		return fmt.Errorf("cannot render function %q", c.Name)
	}

	r.str(name)
	return r.paren(func() error { return r.list(c.Args, ", ") })
}

func (r *renderer) writeSubquery(s queryplan.Subquery) error {
	body := func() error {
		switch s.Kind {
		case queryplan.SubqueryExists:
			r.str("SELECT 1")
		case queryplan.SubqueryScalar:
			// The projection of a to-one hop. No row correlates -> SQL NULL, which is the
			// missing-attribute error the check side raises (#375).
			r.str("SELECT ")
			if err := r.write(s.Select); err != nil {
				return err
			}
		case queryplan.SubqueryCount:
			r.str("SELECT count(*)")
		default:
			return fmt.Errorf("cannot render subquery kind %d", s.Kind)
		}

		r.str(" FROM ")
		for i, item := range s.From {
			if i > 0 {
				r.str(", ")
			}
			r.str(quoteIdent(item.Table), " AS ", quoteIdent(item.Alias))
		}

		r.str(" WHERE ")
		if err := r.write(s.Correlate); err != nil {
			return err
		}
		if s.Where != nil {
			r.str(" AND ")
			return r.write(s.Where)
		}
		return nil
	}

	if s.Kind == queryplan.SubqueryExists {
		return r.paren(func() error {
			r.str("EXISTS ")
			return r.paren(body)
		})
	}
	return r.paren(body)
}

var cmpSymbols = map[queryplan.CmpOp]string{
	queryplan.OpEq: "=",
	queryplan.OpNe: "<>",
	queryplan.OpLt: "<",
	queryplan.OpLe: "<=",
	queryplan.OpGt: ">",
	queryplan.OpGe: ">=",
}

var arithSymbols = map[queryplan.ArithOp]string{
	queryplan.OpAdd:  "+",
	queryplan.OpSub:  "-",
	queryplan.OpMult: "*",
	queryplan.OpDiv:  "/",
	queryplan.OpMod:  "%",
}

// symbol spells an operator through its table, refusing one the table does not know rather than
// guessing: a wrong operator is valid SQL that quietly returns a different row set.
func symbol[Op ~string](symbols map[Op]string, kind string, op Op) (string, error) {
	s, ok := symbols[op]
	if !ok {
		return "", fmt.Errorf("cannot render %s %q", kind, op)
	}
	return s, nil
}

var functionNames = map[queryplan.FuncName]string{
	queryplan.FuncCharLength: "char_length",
	queryplan.FuncReplace:    "replace",
	queryplan.FuncNullIf:     "nullif",
}
