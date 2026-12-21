// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

package cerbospgx

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/jackc/pgx/v5"
)

// Querier is the part of a *pgx.Conn, *pgxpool.Pool or pgx.Tx that CheckColumns reads the catalog
// through.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ErrColumnType wraps every column CheckColumns refuses.
var ErrColumnType = errors.New("cerbospgx: column type not supported for its declared ValueType")

// columnTypes lists, for each ValueType, the PostgreSQL types the translation is exact for. Any
// other type is refused: the translation compares the column as one of these, and PostgreSQL
// would coerce another type, or the parameter, in a way CEL does not.
var columnTypes = map[ValueType][]string{
	ValueDefault:   {"text", "character varying", "smallint", "integer", "bigint", "double precision", "boolean"},
	ValueString:    {"text", "character varying"},
	ValueNumber:    {"smallint", "integer", "bigint", "double precision", "numeric"},
	ValueFloat:     {"real"},
	ValueBool:      {"boolean"},
	ValueTimestamp: {"timestamp with time zone"},
	ValueUUID:      {"uuid"},
	ValueChar:      {"character"},
	ValueDate:      {"date"},
}

const columnTypeQuery = `SELECT format_type(t.oid, NULL), t.typtype::text
FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
WHERE a.attrelid = to_regclass(quote_ident($1)) AND a.attname = $2 AND a.attnum > 0 AND NOT a.attisdropped`

// CheckColumns reads the type of every column mapper maps, with table as the resource table, and
// refuses one whose type the adapter does not translate exactly for its declared ValueType. Call it
// once at startup, against the database the filters run on.
//
// A char(n), uuid, date or enum column needs ValueChar, ValueUUID, ValueDate or ValueEnum, and a
// timestamp needs ValueTimestamp on a timestamptz column, a real needs ValueFloat and a numeric
// ValueNumber. A type with no ValueType at all, such as json or an array, is refused.
func CheckColumns(ctx context.Context, q Querier, table string, mapper MapperMap) error {
	var columns []mappedColumn
	references := make([]string, 0, len(mapper))
	for reference := range mapper {
		references = append(references, reference)
	}
	sort.Strings(references)
	for _, reference := range references {
		columns = collectColumns(columns, reference, table, mapper[reference])
	}

	var errs []error
	for _, c := range columns {
		var typeName, typeType string
		err := q.QueryRow(ctx, columnTypeQuery, c.table, c.column).Scan(&typeName, &typeType)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			errs = append(errs, fmt.Errorf("%w: %s: table %q has no column %q", ErrColumnType, c.reference, c.table, c.column))
			continue
		case err != nil:
			return fmt.Errorf("cerbospgx: reading the type of %s.%s: %w", c.table, c.column, err)
		}
		if !supported(c.valueType, typeName, typeType) {
			errs = append(errs, fmt.Errorf("%w: %s: column %s.%s is %s; %s", ErrColumnType, c.reference, c.table, c.column, typeName, advice(typeName, typeType)))
		}
	}
	return errors.Join(errs...)
}

type mappedColumn struct {
	reference string
	table     string
	column    string
	valueType ValueType
}

func collectColumns(out []mappedColumn, reference, table string, e Entry) []mappedColumn {
	if e.Relation != nil {
		r := e.Relation
		if r.Field != nil {
			out = collectColumns(out, reference+"[]", r.Table, *r.Field)
		}
		names := make([]string, 0, len(r.Fields))
		for name := range r.Fields {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			out = collectColumns(out, reference+"[]."+name, r.Table, r.Fields[name])
		}
		return out
	}
	if e.Column == "" {
		return out
	}
	switch {
	case e.ScalarRelation != nil:
		table = e.ScalarRelation.Table
	case e.Qualifier != "":
		table = e.Qualifier
	}
	return append(out, mappedColumn{reference: reference, table: table, column: e.Column, valueType: e.ValueType})
}

func supported(v ValueType, typeName, typeType string) bool {
	if v == ValueEnum {
		return typeType == "e"
	}
	return slices.Contains(columnTypes[v], typeName)
}

func advice(typeName, typeType string) string {
	if typeType == "e" {
		return "declare ValueType ValueEnum"
	}
	for _, v := range []ValueType{ValueChar, ValueUUID, ValueDate, ValueTimestamp, ValueFloat, ValueString, ValueNumber, ValueBool} {
		if slices.Contains(columnTypes[v], typeName) {
			return "declare ValueType " + valueTypeNames[v]
		}
	}
	return "the adapter cannot compare this type exactly as CEL does; leave the attribute unmapped"
}

var valueTypeNames = map[ValueType]string{
	ValueChar: "ValueChar", ValueUUID: "ValueUUID", ValueDate: "ValueDate", ValueTimestamp: "ValueTimestamp",
	ValueFloat: "ValueFloat", ValueString: "ValueString", ValueNumber: "ValueNumber", ValueBool: "ValueBool",
}
