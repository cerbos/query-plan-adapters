// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

package cerbosent

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/sql"

	"github.com/cerbos/query-plan-adapters/ent/internal/queryplan"
)

// The renderer emits the translated plan through ent's own SQL builder rather than assembling a
// string. Identifier quoting and placeholder syntax differ across the dialects ent supports
// (`?` on MySQL and SQLite, `$n` on PostgreSQL), and `sql.Builder` already applies the right one
// for the dialect the caller's client is configured with — so the adapter never has to know which
// database it is talking to, and a bound value can never be spliced into the SQL text.

// SQLiteTimestampLayout is the textual layout this adapter binds time values in on SQLite.
//
// SQLite has no temporal type, so a timestamp column is text and comparisons are lexicographic.
// That only agrees with chronological order if every value is fixed width and in the same zone,
// which is what this layout guarantees — Go's RFC3339Nano trims trailing zeros from the fraction
// and would order "…:05.5Z" after "…:05.12Z". Callers storing timestamps for SQLite must write
// them in this layout.
const SQLiteTimestampLayout = "2006-01-02T15:04:05.000000000Z"

// render lowers the expression tree into an ent predicate.
//
// A `sql.Predicate` is lazy: its closure runs when the caller's query is built, which is far too
// late for a shape this adapter cannot express — by then the query is already being assembled and
// the failure reads as a malformed statement rather than a refusal to translate. So the tree is
// written once into a throwaway builder first, purely to surface that error from Translate.
func render(e queryplan.Expr, d string) (*sql.Predicate, error) {
	probe := &sql.Builder{}
	probe.SetDialect(d)
	if err := write(probe, e); err != nil {
		return nil, err
	}

	return predicateFor(e), nil
}

// predicateFor wraps the tree in the lazy predicate ent hands to a selector.
//
// A failure on this pass can only be reported by recording it on the builder — the callback returns
// nothing — and it has to be recorded on the builder the callback was *given*: sql.Builder.Wrap
// hands nested callbacks a fresh builder and copies back only its string and args, so an error
// added there is dropped. write therefore carries errors out through wrap's return value rather than
// calling AddError itself. See TestRenderErrorsEscapeNestedParentheses.
func predicateFor(e queryplan.Expr) *sql.Predicate {
	return sql.P(func(b *sql.Builder) {
		if err := write(b, e); err != nil {
			b.AddError(err)
		}
	})
}

// bindValue records a parameter, applying the two dialect-specific adjustments a bound plan value
// needs.
func bindValue(b *sql.Builder, v any) {
	if b.Dialect() == dialect.SQLite {
		// SQLite has no temporal type, so an instant is stored and compared as text.
		if ts, ok := v.(time.Time); ok {
			b.Arg(ts.UTC().Format(SQLiteTimestampLayout))
			return
		}
	}

	if _, ok := v.(string); ok && b.Dialect() == dialect.MySQL {
		b.WriteString("CONVERT(")
		b.Arg(v)
		b.WriteString(" USING utf8mb4) COLLATE " + mysqlExactCollation)
		return
	}

	b.Arg(v)

	// PostgreSQL infers an untyped `$n` from the context it appears in, and in an expression such
	// as `CAST(col AS double precision) / $1` there is nothing to infer from — it falls back to
	// text and the query dies with "operator does not exist". Since CEL numbers are doubles and
	// the plan is the only thing that knows a literal's type, say it explicitly. SQLite and MySQL
	// infer from the bound value itself and need no annotation.
	if b.Dialect() == dialect.Postgres {
		if t := postgresParamType(v); t != "" {
			b.WriteString("::").WriteString(t)
		}
	}
}

func postgresParamType(v any) string {
	switch v.(type) {
	case bool:
		return "boolean"
	case float32, float64:
		return "double precision"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "bigint"
	case time.Time:
		return "timestamptz"
	case string:
		return "text"
	default:
		return ""
	}
}

// write emits one expression node. A single type switch over the tree is clearer here than
// dispatching through a visitor, and each arm is only a few lines.
//
//nolint:gocyclo // See above: the switch is wide but flat.
func write(b *sql.Builder, e queryplan.Expr) error {
	switch t := e.(type) {
	case queryplan.Column:
		writeColumn(b, t)
		return nil

	case queryplan.Lit:
		return writeLit(b, t)

	case queryplan.BoolConst:
		// Spelled as a tautology rather than the TRUE/FALSE keywords: MySQL accepts both, but a
		// bare boolean literal is not portable to every dialect ent targets.
		if t.V {
			b.WriteString("(1 = 1)")
		} else {
			b.WriteString("(1 = 0)")
		}
		return nil

	case queryplan.Cmp:
		return writeCmp(b, t)

	case queryplan.Arith:
		op, err := symbol(arithSymbols, "arithmetic", t.Op)
		if err != nil {
			return err
		}
		return writeBinary(b, op, t.L, t.R)

	case queryplan.Concat:
		// The same dialect-correct spelling the escaping path already uses: CONCAT() on MySQL,
		// where `||` is logical OR, and `||` elsewhere. Both propagate NULL here, which is what
		// keeps a row whose operand is a missing attribute excluded under either polarity.
		return writeConcat(b, []queryplan.Expr{t.L, t.R})

	case queryplan.NotDistinct:
		if t.Untyped && collated(b.Dialect(), queryplan.OpEq) {
			return errUntypedComparison
		}
		return writeNotDistinct(b, t)

	case queryplan.Logic:
		sep := " OR "
		if t.And {
			sep = " AND "
		}
		return wrap(b, func(b *sql.Builder) error {
			return writeSeparated(b, t.Xs, sep)
		})

	case queryplan.Not:
		return wrap(b, func(b *sql.Builder) error {
			b.WriteString("NOT ")
			return write(b, t.X)
		})

	case queryplan.IsNull:
		return wrap(b, func(b *sql.Builder) error {
			if err := write(b, t.X); err != nil {
				return err
			}
			if t.Negate {
				b.WriteString(" IS NOT NULL")
			} else {
				b.WriteString(" IS NULL")
			}
			return nil
		})

	case queryplan.TruthTest:
		return writeTruthTest(b, t)

	case queryplan.Like:
		return writeLike(b, t)

	case queryplan.InList:
		return writeIn(b, t)

	case queryplan.Case:
		return writeCase(b, t)

	case queryplan.Call:
		return writeCall(b, t)

	case queryplan.Cast:
		return writeCast(b, t)

	case queryplan.Subquery:
		return writeSubquery(b, t)

	case queryplan.Fold:
		return writeFold(b, t)

	default:
		return fmt.Errorf("cannot render expression of type %T", e)
	}
}

func writeLit(b *sql.Builder, t queryplan.Lit) error {
	if t.V == nil {
		b.WriteString("NULL")
		return nil
	}
	if s, ok := t.V.(string); ok && strings.ContainsRune(s, 0) {
		return errPostgresNUL
	}
	bindValue(b, t.V)
	return nil
}

func writeCmp(b *sql.Builder, t queryplan.Cmp) error {
	if t.Untyped && collated(b.Dialect(), t.Op) {
		return errUntypedComparison
	}
	if b.Dialect() != dialect.SQLite {
		t = queryplan.OnMicrosecondGrid(t)
	}
	op, err := symbol(cmpSymbols, "comparison", t.Op)
	if err != nil {
		return err
	}
	if b.Dialect() == dialect.Postgres && (t.Op == queryplan.OpEq || t.Op == queryplan.OpNe) {
		if col, constants, typ, ok := queryplan.PostgresNativeEquality(t.L, t.R); ok {
			writeNative(b, col, op, constants, typ)
			return nil
		}
	}
	if b.Dialect() == dialect.Postgres && t.Op == queryplan.OpEq {
		if col, constants, ok := queryplan.PostgresCharPrefilterEquality(t.L, t.R); ok {
			return writePrefiltered(b, col, constants, func(b *sql.Builder) error {
				return writeBinary(b, op, t.L, t.R)
			})
		}
	}
	if b.Dialect() == dialect.Postgres && t.Op != queryplan.OpEq && t.Op != queryplan.OpNe &&
		(isText(t.L) || isText(t.R)) {
		return wrap(b, func(b *sql.Builder) error {
			if err := writeCollated(b, t.L, `"C"`); err != nil {
				return err
			}
			b.WriteString(" ").WriteString(op).WriteString(" ")
			return writeCollated(b, t.R, `"C"`)
		})
	}
	return writeBinary(b, op, t.L, t.R)
}

func writeLike(b *sql.Builder, t queryplan.Like) error {
	if b.Dialect() == dialect.SQLite {
		return writeSQLiteLike(b, t)
	}
	return wrap(b, func(b *sql.Builder) error {
		if err := write(b, t.Receiver); err != nil {
			return err
		}
		b.WriteString(" LIKE ")
		if err := write(b, t.Pattern); err != nil {
			return err
		}
		// The escape character is bound rather than inlined so no dialect's string-literal
		// backslash handling can change its meaning.
		b.WriteString(" ESCAPE ")
		b.Arg(`\`)
		return nil
	})
}

func writeIn(b *sql.Builder, t queryplan.InList) error {
	if col, constants, typ, ok := queryplan.PostgresNative(t.X, t.Vs); ok && b.Dialect() == dialect.Postgres {
		writeNative(b, col, "IN", constants, typ)
		return nil
	}
	if b.Dialect() == dialect.MySQL {
		return writeMySQLInList(b, t)
	}
	if col, constants, ok := queryplan.PostgresCharPrefilter(t.X, t.Vs); ok && b.Dialect() == dialect.Postgres {
		return writePrefiltered(b, col, constants, func(b *sql.Builder) error { return writeInList(b, t) })
	}
	return writeInList(b, t)
}

// wrap emits a parenthesised group, propagating an error out of the closure.
func wrap(b *sql.Builder, f func(*sql.Builder) error) error {
	var err error
	b.Wrap(func(b *sql.Builder) {
		err = f(b)
	})
	return err
}

func writeInList(b *sql.Builder, in queryplan.InList) error {
	return wrap(b, func(b *sql.Builder) error {
		if err := write(b, in.X); err != nil {
			return err
		}
		b.WriteString(" IN ")
		return wrap(b, func(b *sql.Builder) error {
			return writeSeparated(b, in.Vs, ", ")
		})
	})
}

// writeMySQLInList keeps MySQL 9.7 from rounding a list to integers. When the left side is a BIGINT
// expression other than a bare column (a to-one subquery, a CASE), it converts each member to
// BIGINT first, so a stored 2 is IN (2.5, 5). `=` does not, and neither does 8.4. Members BIGINT
// cannot hold exactly are therefore compared as doubles, which is how MySQL compares the two types
// everywhere else.
func writeMySQLInList(b *sql.Builder, in queryplan.InList) error {
	if _, column := in.X.(queryplan.Column); column {
		return writeInList(b, in)
	}
	var exact, inexact []queryplan.Expr
	for _, v := range in.Vs {
		if lit, ok := v.(queryplan.Lit); ok && !fitsBigint(lit.V) {
			inexact = append(inexact, v)
		} else {
			exact = append(exact, v)
		}
	}
	if len(inexact) == 0 {
		return writeInList(b, in)
	}
	asDouble := queryplan.InList{X: queryplan.Cast{X: in.X, To: queryplan.CastFloat}, Vs: inexact}
	if len(exact) == 0 {
		return writeInList(b, asDouble)
	}
	return wrap(b, func(b *sql.Builder) error {
		if err := writeInList(b, queryplan.InList{X: in.X, Vs: exact}); err != nil {
			return err
		}
		b.WriteString(" OR ")
		return writeInList(b, asDouble)
	})
}

// fitsBigint is false only for a float64 that converting to BIGINT would change.
func fitsBigint(v any) bool {
	f, ok := v.(float64)
	return !ok || (f == math.Trunc(f) && f >= math.MinInt64 && f < math.MaxInt64)
}

// mysqlExactCollation is byte-exact and NO PAD, as CEL's string comparison is. MySQL's default,
// utf8mb4_0900_ai_ci, folds case and accents, so every string literal and declared string column
// is compared under it; an explicit COLLATE on either operand decides the comparison.
const mysqlExactCollation = "utf8mb4_0900_bin"

func writeColumn(b *sql.Builder, c queryplan.Column) {
	switch b.Dialect() {
	case dialect.MySQL:
		if !c.Type.IsString() {
			writeColumnName(b, c)
			return
		}
		b.WriteString("(")
		if c.Type == queryplan.ValueDate {
			b.WriteString("CONVERT(DATE_FORMAT(")
			writeColumnName(b, c)
			b.WriteString(", '%Y-%m-%d') USING utf8mb4)")
		} else {
			writeColumnName(b, c)
		}
		b.WriteString(" COLLATE " + mysqlExactCollation + ")")
	case dialect.Postgres:
		switch c.Type {
		case queryplan.ValueUUID, queryplan.ValueEnum:
			writeColumnName(b, c)
			b.WriteString("::text")
		case queryplan.ValueChar:
			// A cast to text drops char(n)'s padding; the output function keeps it, as the driver does.
			b.WriteString("textin(bpcharout(")
			writeColumnName(b, c)
			b.WriteString("))")
		case queryplan.ValueDate:
			b.WriteString("to_char(")
			writeColumnName(b, c)
			b.WriteString(", 'YYYY-MM-DD')")
		default:
			writeColumnName(b, c)
		}
	default:
		if c.Type == queryplan.ValueDate {
			// SQLite has no date type: ent writes a time as text whose first ten characters are its date.
			b.WriteString("substr(")
			writeColumnName(b, c)
			b.WriteString(", 1, 10)")
			return
		}
		writeColumnName(b, c)
	}
}

func writeColumnName(b *sql.Builder, c queryplan.Column) {
	if c.Qualifier != "" {
		b.Ident(c.Qualifier).WriteByte('.')
	}
	b.Ident(c.Name)
}

// writeNative writes col op constants in the column's own type, as queryplan.PostgresNative found.
func writeNative(b *sql.Builder, col queryplan.Column, op string, constants []any, typ string) {
	b.Wrap(func(b *sql.Builder) {
		writeColumnName(b, col)
		b.WriteString(" " + op + " ")
		if op == "IN" {
			b.WriteString("(")
		}
		for i, v := range constants {
			if i > 0 {
				b.WriteString(", ")
			}
			b.Arg(v)
			b.WriteString("::" + typ)
		}
		if op == "IN" {
			b.WriteString(")")
		}
	})
}

// writePrefiltered writes exact after the same membership test on a char(n) column as bpchar,
// which its index serves, as queryplan.PostgresCharPrefilter found.
func writePrefiltered(b *sql.Builder, col queryplan.Column, constants []any, exact func(*sql.Builder) error) error {
	return wrap(b, func(b *sql.Builder) error {
		writeNative(b, col, "IN", constants, "bpchar")
		b.WriteString(" AND ")
		return exact(b)
	})
}

// errPostgresNUL refuses a string literal holding NUL on every dialect, for one behaviour across
// stores: PostgreSQL rejects it as a parameter and so would fail the whole query.
var errPostgresNUL = errors.New("a string constant holding a NUL character is not supported: PostgreSQL text cannot hold one")

// errUntypedComparison refuses a comparison between two attributes neither of which declares a
// ValueType. The store compares them under the columns' own collation: on MySQL every comparison,
// as utf8mb4_0900_ai_ci folds case and accents, and on PostgreSQL an ordering, as a linguistic
// collation does not order by code point.
var errUntypedComparison = errors.New(
	"a comparison between two attributes follows the columns' collation unless one declares a " +
		"ValueType; declare a string column's ValueType as ValueString",
)

func collated(d string, op queryplan.CmpOp) bool {
	switch d {
	case dialect.MySQL:
		return true
	case dialect.Postgres:
		return op != queryplan.OpEq && op != queryplan.OpNe
	}
	return false
}

// isText reports whether e is known to be a string, so a PostgreSQL ordering over it can be
// read under "C": a linguistic collation does not order strings by code point, as CEL does.
func isText(e queryplan.Expr) bool {
	switch t := e.(type) {
	case queryplan.Lit:
		_, ok := t.V.(string)
		return ok
	case queryplan.Column:
		return t.Type.IsString()
	case queryplan.Subquery:
		return t.Kind == queryplan.SubqueryScalar && isText(t.Select)
	case queryplan.Concat:
		return true
	case queryplan.Cast:
		return t.To == queryplan.CastText
	case queryplan.Call:
		return t.Name == queryplan.FuncConcat || t.Name == queryplan.FuncReplace
	}
	return false
}

func writeCollated(b *sql.Builder, e queryplan.Expr, collation string) error {
	if !isText(e) {
		return write(b, e)
	}
	return wrap(b, func(b *sql.Builder) error {
		if err := write(b, e); err != nil {
			return err
		}
		b.WriteString(" COLLATE ").WriteString(collation)
		return nil
	})
}

func writeBinary(b *sql.Builder, symbol string, l, r queryplan.Expr) error {
	return wrap(b, func(b *sql.Builder) error {
		if err := write(b, l); err != nil {
			return err
		}
		b.WriteString(" ").WriteString(symbol).WriteString(" ")
		return write(b, r)
	})
}

// writeNotDistinct emits null-safe equality, using each dialect's own operator.
//
// The obvious portable expansion — `L = R OR (L IS NULL AND R IS NULL)` — is subtly wrong: with
// exactly one side NULL the first disjunct is UNKNOWN and the second is FALSE, so the whole
// expression is UNKNOWN rather than FALSE. That distinction is invisible under a positive test and
// decisive under a negated one, which is exactly what `!(x in coll)` is.
func writeNotDistinct(b *sql.Builder, t queryplan.NotDistinct) error {
	op := "IS NOT DISTINCT FROM"
	switch b.Dialect() {
	case dialect.SQLite:
		op = "IS"
	case dialect.MySQL:
		op = "<=>"
	}
	return writeBinary(b, op, t.L, t.R)
}

// writeTruthTest collapses three-valued logic to two values.
//
// `IS TRUE` / `IS FALSE` are not available on every dialect ent supports, so the test is expanded
// into comparisons that mean the same thing wherever booleans are stored as 0/1 or as a native
// boolean: `x = TRUE`, `x = FALSE`, and `x IS NULL`.
//
// The comparison is NULL rather than FALSE for a NULL operand, which reads the same wherever the
// test is a condition. Its negation would be NULL too, where `IS NOT TRUE` is TRUE, so a negated
// test is spelled `COALESCE(x <> TRUE, TRUE)`.
func writeTruthTest(b *sql.Builder, t queryplan.TruthTest) error {
	switch t.Want {
	case queryplan.TruthUnknown:
		return write(b, queryplan.IsNull{X: t.X, Negate: t.Negate})

	case queryplan.TruthTrue, queryplan.TruthFalse:
		// PostgreSQL types an untyped NULL beside a parameter as text, which a boolean cannot bind to.
		if lit, ok := t.X.(queryplan.Lit); ok && lit.V == nil {
			return write(b, queryplan.BoolConst{V: t.Negate})
		}
		compare := func(symbol string) func(*sql.Builder) error {
			return func(b *sql.Builder) error {
				if err := write(b, t.X); err != nil {
					return err
				}
				b.WriteString(symbol)
				b.Arg(t.Want == queryplan.TruthTrue)
				return nil
			}
		}
		if !t.Negate {
			return wrap(b, compare(" = "))
		}
		b.WriteString("COALESCE")
		return wrap(b, func(b *sql.Builder) error {
			if err := wrap(b, compare(" <> ")); err != nil {
				return err
			}
			b.WriteString(", ")
			return write(b, queryplan.BoolConst{V: true})
		})

	default:
		return fmt.Errorf("cannot render truth value %d", t.Want)
	}
}

func writeCase(b *sql.Builder, t queryplan.Case) error {
	return wrap(b, func(b *sql.Builder) error {
		b.WriteString("CASE")
		if t.Subject != nil {
			b.WriteString(" ")
			if err := write(b, t.Subject); err != nil {
				return err
			}
		}
		for _, w := range t.Whens {
			b.WriteString(" WHEN ")
			if err := write(b, w.Cond); err != nil {
				return err
			}
			b.WriteString(" THEN ")
			if err := write(b, w.Then); err != nil {
				return err
			}
		}
		if t.Else != nil {
			b.WriteString(" ELSE ")
			if err := write(b, t.Else); err != nil {
				return err
			}
		}
		b.WriteString(" END")
		return nil
	})
}

func writeCall(b *sql.Builder, c queryplan.Call) error {
	// Concatenation must propagate NULL, so that a missing attribute in a dynamic LIKE pattern
	// leaves the match UNKNOWN rather than becoming an empty string that matches.
	//
	// SQLite and PostgreSQL spell that `||`. MySQL does NOT: outside PIPES_AS_CONCAT mode `||`
	// is logical OR, so the pattern would collapse to a boolean and the match would silently
	// fail. Its CONCAT() is NULL-propagating (unlike PostgreSQL's, which skips NULLs), so it is
	// the right spelling there and only there.
	if c.Name == queryplan.FuncConcat {
		return writeConcat(b, c.Args)
	}

	// CEL's size() counts Unicode code points. SQLite's and PostgreSQL's length() do too, but
	// MySQL's LENGTH() counts bytes — "héllo🚀" is 6 to CEL and 10 to MySQL — so it needs
	// CHAR_LENGTH instead. SQLite's stops at the first NUL, and its replace() cannot match one, so
	// each NUL becomes a space inside the string's JSON text, where it is the escape \u0000.
	if c.Name == queryplan.FuncCharLength && b.Dialect() == dialect.SQLite {
		b.WriteString(`length(json_extract(replace(replace(replace(json_quote(`)
		if err := write(b, c.Args[0]); err != nil {
			return err
		}
		b.WriteString(`), '\\', char(1)), '\u0000', ' '), char(1), '\\'), '$'))`)
		return nil
	}

	// Truncation toward zero: MySQL spells it TRUNCATE(x, 0), and SQLite builds trunc() only with
	// its optional math functions, where a CAST to INTEGER truncates a REAL in every build.
	if c.Name == queryplan.FuncTrunc && b.Dialect() != dialect.Postgres {
		open, end := "truncate", ", 0)"
		if b.Dialect() == dialect.SQLite {
			open, end = "CAST", " AS integer)"
		}
		b.WriteString(open).WriteString("(")
		if err := write(b, c.Args[0]); err != nil {
			return err
		}
		b.WriteString(end)
		return nil
	}

	name := functionNames[c.Name]
	if c.Name == queryplan.FuncCharLength && b.Dialect() == dialect.MySQL {
		name = "char_length"
	}
	if name == "" {
		return fmt.Errorf("cannot render function %q", c.Name)
	}

	b.WriteString(name)
	return wrap(b, func(b *sql.Builder) error {
		return writeSeparated(b, c.Args, ", ")
	})
}

// writeSQLiteLike matches a Like's needle without LIKE, which SQLite reads only up to a string's
// first NUL: instr() and = compare every byte, and hex() keeps a suffix aligned to whole bytes.
// Each is case-sensitive, as CEL is, whatever case_sensitive_like says, and propagates NULL.
func writeSQLiteLike(b *sql.Builder, t queryplan.Like) error {
	return wrap(b, func(b *sql.Builder) error {
		operands := func(open, sep, end string) error {
			b.WriteString(open)
			if err := write(b, t.Receiver); err != nil {
				return err
			}
			b.WriteString(sep)
			if err := write(b, t.Needle); err != nil {
				return err
			}
			b.WriteString(end)
			return nil
		}
		switch t.Anchor {
		case queryplan.LikeContains:
			return operands("instr(", ", ", ") > 0")
		case queryplan.LikeStartsWith:
			return operands("instr(", ", ", ") = 1")
		case queryplan.LikeEndsWith:
			// hex() reads NULL as '', so NULL is propagated by hand.
			if err := operands("CASE WHEN ", " IS NOT NULL AND ", " IS NOT NULL THEN "); err != nil {
				return err
			}
			return operands("hex(", ") LIKE '%' || hex(", ") END")
		default:
			return operands("", " = ", "")
		}
	})
}

// writeConcat joins strings, propagating NULL.
func writeConcat(b *sql.Builder, args []queryplan.Expr) error {
	separator := " || "
	if b.Dialect() == dialect.MySQL {
		b.WriteString("CONCAT")
		separator = ", "
	}
	return wrap(b, func(b *sql.Builder) error {
		return writeSeparated(b, args, separator)
	})
}

// writeSeparated writes each expression in turn, separated by separator.
func writeSeparated(b *sql.Builder, args []queryplan.Expr, separator string) error {
	for i, arg := range args {
		if i > 0 {
			b.WriteString(separator)
		}
		if err := write(b, arg); err != nil {
			return err
		}
	}
	return nil
}

func writeCast(b *sql.Builder, t queryplan.Cast) error {
	target, err := castType(b.Dialect(), t.To)
	if err != nil {
		return err
	}

	b.WriteString("CAST")
	if err := wrap(b, func(b *sql.Builder) error {
		if err := write(b, t.X); err != nil {
			return err
		}
		b.WriteString(" AS ").WriteString(target)
		return nil
	}); err != nil {
		return err
	}
	if b.Dialect() == dialect.MySQL && t.To == queryplan.CastText {
		// CHAR inherits the connection collation, even when the source column is case-sensitive.
		// Keep character semantics (including size()) and compare without case folding or padding.
		b.WriteString(" COLLATE utf8mb4_0900_bin")
	}
	return nil
}

func writeSubquery(b *sql.Builder, s queryplan.Subquery) error {
	return wrap(b, func(b *sql.Builder) error {
		if s.Kind == queryplan.SubqueryExists {
			b.WriteString("EXISTS ")
		}

		return wrap(b, func(b *sql.Builder) error {
			switch s.Kind {
			case queryplan.SubqueryExists:
				b.WriteString("SELECT 1")
			case queryplan.SubqueryScalar:
				// The projection of a to-one hop. No row correlates -> SQL NULL, which is the
				// missing-attribute error the check side raises (#375).
				b.WriteString("SELECT ")
				if err := write(b, s.Select); err != nil {
					return err
				}
			case queryplan.SubqueryCount:
				b.WriteString("SELECT COUNT(*)")
			default:
				return fmt.Errorf("cannot render subquery kind %d", s.Kind)
			}

			if err := writeFrom(b, s.From, s.Correlate); err != nil {
				return err
			}
			if s.Where != nil {
				b.WriteString(" AND ")
				where := s.Where
				if b.Dialect() == dialect.MySQL {
					where = dependent(where)
				}
				if err := write(b, where); err != nil {
					return err
				}
			}
			return nil
		})
	})
}

// dependent keeps an EXISTS nested in another subquery's WHERE a dependent subquery on MySQL,
// which otherwise merges a bare [NOT] EXISTS conjunct into a semijoin or antijoin of the enclosing
// subquery and materialises it again for every outer row. EXISTS is never NULL, so comparing it
// with TRUE selects the same rows. The outermost EXISTS stays bare: there the semijoin runs once.
func dependent(e queryplan.Expr) queryplan.Expr {
	switch x := e.(type) {
	case queryplan.Subquery:
		if x.Kind == queryplan.SubqueryExists {
			return queryplan.TruthTest{X: x, Want: queryplan.TruthTrue}
		}
	case queryplan.Not:
		return queryplan.Not{X: dependent(x.X)}
	case queryplan.Logic:
		operands := make([]queryplan.Expr, len(x.Xs))
		for i, operand := range x.Xs {
			operands[i] = dependent(operand)
		}
		return queryplan.Logic{And: x.And, Xs: operands}
	}
	return e
}

// writeFrom writes the FROM list of a correlated subquery and the predicate that correlates it.
func writeFrom(b *sql.Builder, from []queryplan.FromItem, correlate queryplan.Expr) error {
	b.WriteString(" FROM ")
	for i, item := range from {
		if i > 0 {
			b.Comma()
		}
		b.Ident(item.Table).WriteString(" AS ").Ident(item.Alias)
	}
	b.WriteString(" WHERE ")
	return write(b, correlate)
}

// writeFold reduces the values a derived table holds, one per correlated row, to one result.
func writeFold(b *sql.Builder, f queryplan.Fold) error {
	return wrap(b, func(b *sql.Builder) error {
		b.WriteString("SELECT ")
		if err := write(b, f.Result); err != nil {
			return err
		}
		b.WriteString(" FROM ")
		if err := wrap(b, func(b *sql.Builder) error {
			b.WriteString("SELECT ")
			if err := write(b, f.Row); err != nil {
				return err
			}
			b.WriteString(" AS ").Ident(queryplan.FoldValue)
			return writeFrom(b, f.From, f.Correlate)
		}); err != nil {
			return err
		}
		b.WriteString(" AS ").Ident(f.Alias)
		return nil
	})
}

// castType spells a CEL conversion for the dialect in use. The three engines ent targets disagree
// on both of these: MySQL spells the text target `char` and has no `double precision`, while
// SQLite's `real` is its only floating type. Getting the float cast wrong is not cosmetic —
// PostgreSQL's `real` is single precision and would silently round a CEL double.
//
// Only the two casts the translator emits have a spelling; see the CastType constants for why there
// is no integer target. A target this does not know is an error rather than a nearest guess: an
// unspelled cast that fell through to a float would compare against a value the policy never named,
// which is the class of quiet over-grant this adapter refuses on principle.
func castType(d string, to queryplan.CastType) (string, error) {
	switch to {
	case queryplan.CastText:
		if d == dialect.MySQL {
			return "char character set utf8mb4", nil
		}
		return "text", nil

	case queryplan.CastFloat:
		switch d {
		case dialect.MySQL:
			return "double", nil
		case dialect.SQLite:
			return "real", nil
		default:
			return "double precision", nil
		}

	default:
		return "", fmt.Errorf("cannot render cast to %q", to)
	}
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
	queryplan.FuncCharLength: "length",
	queryplan.FuncReplace:    "replace",
	queryplan.FuncNullIf:     "nullif",
	queryplan.FuncTrunc:      "trunc",
	queryplan.FuncCount:      "COUNT",
}
