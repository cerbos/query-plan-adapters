// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

package cerbosent_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	responsev1 "github.com/cerbos/cerbos/api/genpb/cerbos/response/v1"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mysql"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	_ "modernc.org/sqlite"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"

	cerbosent "github.com/cerbos/query-plan-adapters/ent"
	"github.com/cerbos/query-plan-adapters/ent/internal/conformanceschema"
)

// Conformance suite (../conformance/README.md, "The harness contract").
//
// The corpus dataset is seeded into each database this adapter claims through WithDialect —
// SQLite, PostgreSQL and MySQL. Then, for each pinned PDP and each golden file, the recorded plan
// is translated by this adapter and executed, and the returned ids are compared with the check()
// decisions recorded next to it. conformance-ledger.json lists the cases this adapter cannot pass,
// and holds for every dialect. No PDP is started: its answers are recorded. This file owns only the
// SQL half — the schemas, the mapping and the seeding; corpus_test.go reads the corpus.

const (
	postgresImage = "postgres:17-alpine"
	mysqlImage    = "mysql:8.4"
)

const (
	resourceTable    = "adversarial_resource"
	tagTable         = "adversarial_tag"
	categoryTable    = "adversarial_category"
	subCategoryTable = "adversarial_sub_category"
	labelTable       = "adversarial_label"
	parentTable      = "adversarial_parent"
	innerTable       = "adversarial_inner"
	numberElemTable  = "adversarial_number_elem"
	boolElemTable    = "adversarial_bool_elem"
)

// -- dialect targets ---------------------------------------------------------------------------
//
// The suite runs end to end against every dialect this adapter claims to support. Ent's builder
// owns quoting and placeholders, but the adapter still makes three dialect-sensitive choices of
// its own — cast spellings, null-safe equality, and timestamp binding — and a dialect the harness
// does not exercise is a dialect this adapter does not actually cover.

// target is one database the whole corpus is replayed against.
type target struct {
	open    func(t *testing.T) *sql.DB
	name    string
	dialect string
	ddl     string
}

func targets() []target {
	return []target{
		{name: "sqlite", dialect: dialect.SQLite, ddl: sqliteDDL, open: openSQLite},
		{name: "postgres", dialect: dialect.Postgres, ddl: postgresDDL, open: openPostgres},
		{name: "mysql", dialect: dialect.MySQL, ddl: mysqlDDL, open: openMySQL},
	}
}

// CEL string matching is case-sensitive; SQLite's LIKE is case-insensitive for ASCII by default,
// which would over-grant on the `string/equals/case-sensitive` and `hierarchy/*` cases. Foreign
// keys are on so the seeded relation graph is genuinely referentially valid.
const sqliteDSN = "file:adversarial?mode=memory&cache=shared" +
	"&_pragma=case_sensitive_like(1)&_pragma=foreign_keys(1)"

const sqliteDDL = `
CREATE TABLE adversarial_resource (
	id                 text PRIMARY KEY,
	a_bool             integer,
	a_string           text,
	a_number           integer,
	a_double           real,
	a_optional_string  text,
	created_by         text    NOT NULL,
	scope              text,
	created_at         text,
	updated_at         text,
	absent             text,
	a_status           text,
	a_uuid             text,
	an_object_id       text,
	a_float            real,
	a_char             text,
	a_letter           text,
	a_date             text,
	a_decimal          real,
	peer_id            text REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_tag (
	pk           integer PRIMARY KEY AUTOINCREMENT,
	tag_id       text NOT NULL,
	name         text,
	position     integer NOT NULL,
	resource_id  text NOT NULL REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_category (
	id           text PRIMARY KEY,
	name         text NOT NULL,
	resource_id  text NOT NULL REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_sub_category (
	id           text PRIMARY KEY,
	name         text NOT NULL,
	category_id  text NOT NULL REFERENCES adversarial_category(id)
);
CREATE TABLE adversarial_label (
	id               text PRIMARY KEY,
	name             text,
	sub_category_id  text NOT NULL REFERENCES adversarial_sub_category(id)
);
CREATE TABLE adversarial_parent (
	id                 text PRIMARY KEY,
	a_bool             integer,
	a_string           text,
	a_number           integer,
	a_optional_string  text,
	resource_id        text    UNIQUE REFERENCES adversarial_resource(id)
);
ALTER TABLE adversarial_resource ADD COLUMN step_parent_id text REFERENCES adversarial_parent(id);
CREATE TABLE adversarial_inner (
	id                 text PRIMARY KEY,
	a_bool             integer,
	a_string           text,
	a_number           integer,
	a_optional_string  text,
	parent_id          text    NOT NULL UNIQUE REFERENCES adversarial_parent(id)
);
CREATE TABLE adversarial_number_elem (
	pk           integer PRIMARY KEY AUTOINCREMENT,
	value        real,
	position     integer NOT NULL,
	resource_id  text NOT NULL REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_bool_elem (
	pk           integer PRIMARY KEY AUTOINCREMENT,
	value        integer,
	position     integer NOT NULL,
	resource_id  text NOT NULL REFERENCES adversarial_resource(id)
);
`

// The PostgreSQL schema uses native boolean and timestamptz columns, so it exercises the typed
// path the SQLite schema cannot: on SQLite a timestamp is text compared lexicographically, here it
// is a real instant.
const postgresDDL = `
CREATE TYPE adversarial_status AS ENUM ('published', 'draft', 'archived');
CREATE TABLE adversarial_resource (
	id                 text PRIMARY KEY,
	a_bool             boolean,
	a_string           text,
	a_number           bigint,
	a_double           double precision,
	a_optional_string  text,
	created_by         text             NOT NULL,
	scope              text,
	created_at         timestamptz,
	updated_at         timestamptz,
	absent             text,
	a_status           adversarial_status,
	a_uuid             uuid,
	an_object_id       text,
	a_float            real,
	a_char             char(5),
	a_letter           char(1),
	a_date             date,
	a_decimal          numeric(12, 2),
	peer_id            text REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_tag (
	pk           bigserial PRIMARY KEY,
	tag_id       text NOT NULL,
	name         text,
	position     integer NOT NULL,
	resource_id  text NOT NULL REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_category (
	id           text PRIMARY KEY,
	name         text NOT NULL,
	resource_id  text NOT NULL REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_sub_category (
	id           text PRIMARY KEY,
	name         text NOT NULL,
	category_id  text NOT NULL REFERENCES adversarial_category(id)
);
CREATE TABLE adversarial_label (
	id               text PRIMARY KEY,
	name             text,
	sub_category_id  text NOT NULL REFERENCES adversarial_sub_category(id)
);
CREATE TABLE adversarial_parent (
	id                 text   PRIMARY KEY,
	a_bool             boolean,
	a_string           text,
	a_number           bigint,
	a_optional_string  text,
	resource_id        text    UNIQUE REFERENCES adversarial_resource(id)
);
ALTER TABLE adversarial_resource ADD COLUMN step_parent_id text REFERENCES adversarial_parent(id);
CREATE TABLE adversarial_inner (
	id                 text   PRIMARY KEY,
	a_bool             boolean,
	a_string           text,
	a_number           bigint,
	a_optional_string  text,
	parent_id          text    NOT NULL UNIQUE REFERENCES adversarial_parent(id)
);
CREATE TABLE adversarial_number_elem (
	pk           bigserial PRIMARY KEY,
	value        double precision,
	position     integer NOT NULL,
	resource_id  text NOT NULL REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_bool_elem (
	pk           bigserial PRIMARY KEY,
	value        boolean,
	position     integer NOT NULL,
	resource_id  text NOT NULL REFERENCES adversarial_resource(id)
);
`

func openSQLite(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("sqlite", sqliteDSN)
	require.NoError(t, err, "opening SQLite")
	t.Cleanup(func() { _ = db.Close() })

	// The shared-cache in-memory database lives only as long as a connection is held, and a
	// pooled connection closing would drop the schema mid-run.
	db.SetMaxOpenConns(1)
	return db
}

// The MySQL schema names no collation, so every string column takes the server default,
// utf8mb4_0900_ai_ci, which folds case and accents: the corpus proves the adapter compares
// strings byte for byte itself (#474).
//
// DATETIME(6) is microsecond-resolution, the same caveat PostgreSQL's timestamptz carries:
// the corpus's a5 seed holds microsecond precision and no finer.
const mysqlDDL = `
CREATE TABLE adversarial_resource (
	id                 varchar(64) PRIMARY KEY,
	a_bool             boolean,
	a_string           varchar(255),
	a_number           bigint,
	a_double           double,
	a_optional_string  varchar(255),
	created_by         varchar(64) NOT NULL,
	scope              varchar(255),
	created_at         datetime(6),
	updated_at         datetime(6),
	absent             text,
	a_status           enum('published', 'draft', 'archived'),
	a_uuid             char(36),
	an_object_id       varchar(24),
	a_float            float,
	a_char             char(5),
	a_letter           char(1),
	a_date             date,
	a_decimal          decimal(12, 2),
	peer_id            varchar(64) REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_tag (
	pk           bigint AUTO_INCREMENT PRIMARY KEY,
	tag_id       varchar(64) NOT NULL,
	name         varchar(255),
	position     int NOT NULL,
	resource_id  varchar(64) NOT NULL REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_category (
	id           varchar(64) PRIMARY KEY,
	name         varchar(255) NOT NULL,
	resource_id  varchar(64) NOT NULL REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_sub_category (
	id           varchar(64) PRIMARY KEY,
	name         varchar(255) NOT NULL,
	category_id  varchar(64) NOT NULL REFERENCES adversarial_category(id)
);
CREATE TABLE adversarial_label (
	id               varchar(64) PRIMARY KEY,
	name             varchar(255),
	sub_category_id  varchar(64) NOT NULL REFERENCES adversarial_sub_category(id)
);
CREATE TABLE adversarial_parent (
	id                 varchar(64) PRIMARY KEY,
	a_bool             boolean,
	a_string           varchar(255),
	a_number           bigint,
	a_optional_string  varchar(255),
	resource_id        varchar(64) UNIQUE REFERENCES adversarial_resource(id)
);
ALTER TABLE adversarial_resource ADD COLUMN step_parent_id varchar(64) REFERENCES adversarial_parent(id);
CREATE TABLE adversarial_inner (
	id                 varchar(64) PRIMARY KEY,
	a_bool             boolean,
	a_string           varchar(255),
	a_number           bigint,
	a_optional_string  varchar(255),
	parent_id          varchar(64) NOT NULL UNIQUE REFERENCES adversarial_parent(id)
);
CREATE TABLE adversarial_number_elem (
	pk           bigint AUTO_INCREMENT PRIMARY KEY,
	value        double,
	position     int NOT NULL,
	resource_id  varchar(64) NOT NULL REFERENCES adversarial_resource(id)
);
CREATE TABLE adversarial_bool_elem (
	pk           bigint AUTO_INCREMENT PRIMARY KEY,
	value        boolean,
	position     int NOT NULL,
	resource_id  varchar(64) NOT NULL REFERENCES adversarial_resource(id)
);
`

func openMySQL(t *testing.T) *sql.DB {
	t.Helper()

	container, err := mysql.Run(t.Context(),
		mysqlImage,
		mysql.WithDatabase("conformance"),
		mysql.WithUsername("conformance"),
		mysql.WithPassword("conformance"),
	)
	require.NoError(t, err, "starting MySQL")
	testcontainers.CleanupContainer(t, container)

	dsn, err := container.ConnectionString(t.Context(), "parseTime=true")
	require.NoError(t, err)

	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err, "opening MySQL")
	t.Cleanup(func() { _ = db.Close() })

	// The module reports readiness from the server log, which MySQL emits once during
	// initialisation and again when it actually accepts connections — the first sighting can
	// hand back a socket that closes mid-DDL ("invalid connection"). Ping until it holds.
	var pingErr error
	for range 30 {
		if pingErr = db.PingContext(t.Context()); pingErr == nil {
			break
		}
		time.Sleep(time.Second)
	}
	require.NoError(t, pingErr, "waiting for MySQL to accept connections")
	return db
}

// postgresInitdbArgs initialises the PostgreSQL leg under ICU's linguistic en-US order, as a
// managed service's default does, so the corpus proves the adapter orders strings by code point
// itself (#489). ADAPTER_TEST_POSTGRES_INITDB_ARGS overrides it.
func postgresInitdbArgs() string {
	if args, ok := os.LookupEnv("ADAPTER_TEST_POSTGRES_INITDB_ARGS"); ok {
		return args
	}
	return "--locale-provider=icu --icu-locale=en-US"
}

func openPostgres(t *testing.T) *sql.DB {
	t.Helper()

	container, err := postgres.Run(t.Context(),
		postgresImage,
		postgres.WithDatabase("conformance"),
		postgres.WithUsername("conformance"),
		postgres.WithPassword("conformance"),
		testcontainers.WithEnv(map[string]string{"POSTGRES_INITDB_ARGS": postgresInitdbArgs()}),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(2*time.Minute),
		),
	)
	require.NoError(t, err, "starting PostgreSQL")
	testcontainers.CleanupContainer(t, container)

	dsn, err := container.ConnectionString(t.Context(), "sslmode=disable")
	require.NoError(t, err)

	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err, "opening PostgreSQL")
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// inferredMapper maps the corpus through the ent schema types in internal/conformanceschema, the
// way an application passes its ent schema: every attribute whose name is an ent field or edge
// (aBool, parent.inner.aString, categories, request.resource.id) is inferred, with its
// relation, joins and value type. The overrides are the shapes no ent schema says: the aliases
// declared under the other null convention (owner, coOwner, obj.inner, tagNames), the ordered
// lists' Position and element column, the flattened mainCategory chain, and `t.id` reading tag_id
// rather than the tag's primary key.
func inferredMapper(tb testing.TB) cerbosent.Mapper {
	tb.Helper()

	const omitted, explicit = cerbosent.NullConventionOmitted, cerbosent.NullConventionExplicit
	tagFields := map[string]cerbosent.SchemaEntry{"id": {Column: "tag_id"}, "name": {Column: "name"}}
	subCategoryFields := map[string]cerbosent.SchemaEntry{
		"name":   {Column: "name"},
		"labels": {Edge: "labels", Element: &cerbosent.SchemaEntry{Column: "name"}, Fields: map[string]cerbosent.SchemaEntry{"name": {Column: "name"}}},
	}
	elements := func(edge string) cerbosent.SchemaEntry {
		return cerbosent.SchemaEntry{Edge: edge, Position: "position", Element: &cerbosent.SchemaEntry{Column: "value", NullConvention: explicit}}
	}

	mapper, err := conformanceschema.CerbosSchema.Mapper("Resource", cerbosent.SchemaMap{
		"request.resource.attr.owner":     {Column: "a_optional_string", NullConvention: explicit},
		"request.resource.attr.coOwner":   {Column: "scope", NullConvention: explicit},
		"request.resource.attr.obj.inner": {Column: "a_string", NullConvention: omitted},

		"request.resource.attr.tags": {Edge: "tags", Position: "position", Element: &cerbosent.SchemaEntry{Column: "name"}, Fields: tagFields},
		"request.resource.attr.tagNames": {
			Edge: "tags", Position: "position", Fields: tagFields,
			Element: &cerbosent.SchemaEntry{Column: "name", NullConvention: explicit},
		},
		"request.resource.attr.aNumberList": elements("number_elems"),
		"request.resource.attr.aBoolList":   elements("bool_elems"),

		"request.resource.attr.mainCategory.subCategories": {Edge: "categories.sub_categories", Element: &cerbosent.SchemaEntry{Column: "name"}, Fields: subCategoryFields},
		"request.resource.attr.mainCategory.subNames":      {Edge: "categories.sub_categories", Element: &cerbosent.SchemaEntry{Column: "name"}, Fields: subCategoryFields},
		"request.resource.attr.mainCategory.name":          {Declared: new(mainCategoryName())},
		"request.resource.attr.obj.aString":                {Declared: new(absentAttribute())},
		// A date column is a time.Time field to ent; the application sends it as YYYY-MM-DD.
		"request.resource.attr.aDate":           {Column: "a_date", ValueType: cerbosent.ValueDate, NullConvention: omitted},
		"request.resource.attr.categories.name": {Declared: new(absentAttribute())},
	}, cerbosent.WithInferredNullConvention(omitted))
	require.NoError(tb, err)
	return mapper
}

// mainCategoryName reads the name of a seed's one category, the to-one mainCategory of check().
func mainCategoryName() cerbosent.Entry {
	return cerbosent.Entry{
		ScalarRelation: &cerbosent.Relation{Table: categoryTable, SourceColumn: "id", TargetColumn: "resource_id"},
		Column:         "name", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted,
	}
}

// absentAttribute maps an attribute no row carries (obj.aString, and categories.name, a field read
// off a list, which CEL rejects) to a column the dataset never fills.
func absentAttribute() cerbosent.Entry {
	return cerbosent.Entry{Column: "absent", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted}
}

// declaredMapper wires the corpus's attribute references onto the schema above with every
// relation, hop and value type written out, the way a mapper without an ent schema does.
//
// `owner` and `tagNames` deliberately alias columns that `aOptionalString` and `tags[].name`
// already cover: the corpus sends those two as EXPLICIT nulls while the originals are omitted when
// NULL, and CEL membership distinguishes null from missing. Mapping both is what lets a single
// schema exercise both conventions.
func declaredMapper() cerbosent.Mapper {
	tags := &cerbosent.Relation{
		Table:        tagTable,
		SourceColumn: "id", TargetColumn: "resource_id",
		Position: "position",
		Field:    &cerbosent.Entry{Column: "name", ValueType: cerbosent.ValueString},
		Fields: map[string]cerbosent.Entry{
			"id": {Column: "tag_id", ValueType: cerbosent.ValueString},
			// Declared, like every other string column: `t.name == 0` is false in CEL, and an
			// undeclared column hands the number to the engine, which coerces (MySQL reads each
			// non-numeric name as 0) or fails to execute (PostgreSQL has no text = double).
			"name": {Column: "name", ValueType: cerbosent.ValueString},
		},
	}

	tagNames := *tags
	tagNames.Field = &cerbosent.Entry{Column: "name", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionExplicit}

	labels := &cerbosent.Relation{
		Table:        labelTable,
		SourceColumn: "id", TargetColumn: "sub_category_id",
		Field:  &cerbosent.Entry{Column: "name", ValueType: cerbosent.ValueString},
		Fields: map[string]cerbosent.Entry{"name": {Column: "name", ValueType: cerbosent.ValueString}},
	}

	subCategories := &cerbosent.Relation{
		Table:        subCategoryTable,
		SourceColumn: "id", TargetColumn: "category_id",
		Field: &cerbosent.Entry{Column: "name", ValueType: cerbosent.ValueString},
		Fields: map[string]cerbosent.Entry{
			"name":   {Column: "name", ValueType: cerbosent.ValueString},
			"labels": {Relation: labels},
		},
	}

	categories := &cerbosent.Relation{
		Table:        categoryTable,
		SourceColumn: "id", TargetColumn: "resource_id",
		Fields: map[string]cerbosent.Entry{
			"name":          {Column: "name", ValueType: cerbosent.ValueString, NotNull: true},
			"subCategories": {Relation: subCategories},
		},
	}

	// mainCategory.* flattens the two-hop chain from the root: the subquery joins through the
	// intermediate category table while only the resource row correlates outwards.
	mainSub := &cerbosent.Relation{
		Table:        subCategoryTable,
		Via:          []cerbosent.Hop{{Table: categoryTable, ChildColumn: "category_id", JoinColumn: "id"}},
		SourceColumn: "id", TargetColumn: "resource_id",
		Field: &cerbosent.Entry{Column: "name", ValueType: cerbosent.ValueString},
		Fields: map[string]cerbosent.Entry{
			"name":   {Column: "name", ValueType: cerbosent.ValueString},
			"labels": {Relation: labels},
		},
	}

	// The two levels of the corpus's real to-one chain. The resource owns at most one parent
	// (`resource_id` is UNIQUE) and a parent at most one inner (`parent_id` is UNIQUE), so each
	// correlation matches at most one row.
	parentRel := &cerbosent.Relation{
		Table:        parentTable,
		SourceColumn: "id", TargetColumn: "resource_id",
	}
	innerRel := &cerbosent.Relation{
		Table:        innerTable,
		Via:          []cerbosent.Hop{{Table: parentTable, ChildColumn: "parent_id", JoinColumn: "id"}},
		SourceColumn: "id", TargetColumn: "resource_id",
	}
	// peer is a foreign key from the resource table to itself; stepParent a second relation into
	// the parent table, held on the resource row. Their string hops are declared, so a comparison
	// between two of them is byte-exact under any collation.
	peerRel := &cerbosent.Relation{
		Table:        resourceTable,
		SourceColumn: "peer_id", TargetColumn: "id",
	}
	stepParentRel := &cerbosent.Relation{
		Table:        parentTable,
		SourceColumn: "step_parent_id", TargetColumn: "id",
	}

	return cerbosent.MapperMap{
		// The primary key, reached as `request.resource.id` rather than through `attr` (the
		// `identifier/*` cases). An adapter that resolves references by stripping a
		// `request.resource.attr.` prefix never sees this name.
		"request.resource.id": {Column: "id"},
		// Declared boolean so `string()` over it spells CEL's "true"/"false" through a CASE
		// rather than a CAST: SQLite and MySQL store a boolean as 1/0 and render "1" where CEL
		// and PostgreSQL render "true", and nothing in the plan names a column's type.
		//
		// Every attribute resources.json omits when its column is NULL is declared
		// NullConventionOmitted: aBool, aString and aNumber (NULL on j3, j1, j2), aOptionalString,
		// aDouble, scope, createdAt, updatedAt, obj.inner and every parent.* hop. A null literal
		// against one is then a missing-attribute error CEL denies, so it is refused rather than
		// rendered as IS NULL (#528).
		"request.resource.attr.aBool": {Column: "a_bool", ValueType: cerbosent.ValueBool, NullConvention: cerbosent.NullConventionOmitted},
		// Declared string so CEL's `+` between two columns resolves to concatenation:
		// the operator is overloaded and the plan carries no operand types, so an
		// undeclared pair fails closed rather than emitting a numeric `+`.
		"request.resource.attr.aString":         {Column: "a_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.aNumber":         {Column: "a_number", ValueType: cerbosent.ValueNumber, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.aDouble":         {Column: "a_double", ValueType: cerbosent.ValueNumber, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.aStatus":         {Column: "a_status", ValueType: cerbosent.ValueEnum, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.aUuid":           {Column: "a_uuid", ValueType: cerbosent.ValueUUID, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.anObjectId":      {Column: "an_object_id", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.aFloat":          {Column: "a_float", ValueType: cerbosent.ValueFloat, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.aChar":           {Column: "a_char", ValueType: cerbosent.ValueChar, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.aLetter":         {Column: "a_letter", ValueType: cerbosent.ValueChar, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.aDate":           {Column: "a_date", ValueType: cerbosent.ValueDate, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.aDecimal":        {Column: "a_decimal", ValueType: cerbosent.ValueNumber, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.aOptionalString": {Column: "a_optional_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.createdBy":       {Column: "created_by"},
		// `owner` and `coOwner` alias columns that `aOptionalString` and `scope` also map, under
		// the OTHER null convention: the corpus sends a real null attribute for them rather than
		// omitting it. Declaring that here is what makes the equality family definite for these
		// two attributes and leaves it untouched for every other mapping.
		"request.resource.attr.owner":     {Column: "a_optional_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionExplicit},
		"request.resource.attr.coOwner":   {Column: "scope", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionExplicit},
		"request.resource.attr.scope":     {Column: "scope", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.createdAt": {Column: "created_at", ValueType: cerbosent.ValueTimestamp, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.updatedAt": {Column: "updated_at", ValueType: cerbosent.ValueTimestamp, NullConvention: cerbosent.NullConventionOmitted},
		// obj.inner is not a real nested column — it mirrors aString, the same trick the
		// other harnesses use for the `obj.inner` cases.
		"request.resource.attr.obj.inner": {Column: "a_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},

		"request.resource.attr.tags":       {Relation: tags},
		"request.resource.attr.tagNames":   {Relation: &tagNames},
		"request.resource.attr.categories": {Relation: categories},

		// The two homogeneous scalar lists, one element per row of a related table, the way
		// tagNames is stored. Declaring the element's type is what lets a literal of another
		// type (`"2" in aNumberList`) be answered false as CEL answers it, rather than handed to
		// an engine that coerces '2' onto a numeric column. A null element is a real null
		// member, as the corpus spells it, so the elements take the explicit-null convention.
		"request.resource.attr.aNumberList": {Relation: elementList(numberElemTable, cerbosent.Entry{ValueType: cerbosent.ValueNumber})},
		"request.resource.attr.aBoolList":   {Relation: elementList(boolElemTable, cerbosent.Entry{ValueType: cerbosent.ValueBool})},

		"request.resource.attr.mainCategory.subCategories": {Relation: mainSub},
		"request.resource.attr.mainCategory.subNames":      {Relation: mainSub},
		"request.resource.attr.mainCategory.name":          mainCategoryName(),
		"request.resource.attr.obj.aString":                absentAttribute(),
		"request.resource.attr.categories.name":            absentAttribute(),

		// The corpus's one REAL to-one chain (the `relation/*` cases). `ScalarRelation` reads one
		// column of the joined row as a correlated scalar subquery; both levels' foreign keys are
		// UNIQUE, which is the to-ONE claim the field's doc comment says the caller is making.
		// `parent.inner` reaches two tables out, so it names the inner table and joins THROUGH
		// the parent with a Hop — the same Via vocabulary mainCategory.subCategories uses.
		// A hop's NULL column, like an absent level, is omitted from the resource, so every hop
		// is declared NullConventionOmitted.
		// The two aBool hops are declared boolean, like the root aBool, because that is what they
		// hold, and an undeclared one keeps the plain CAST that SQLite and MySQL render as 1/0.
		// `parent` itself is the to-one hop, not a column: a CEL map whose keys are the joined
		// row's non-NULL columns. Declared so a macro over it (`collection/exists/map-keys`) meets
		// the translator's own refusal rather than a harness defect.
		"request.resource.attr.parent":                       {ScalarRelation: parentRel},
		"request.resource.attr.parent.inner":                 {ScalarRelation: innerRel},
		"request.resource.attr.parent.aBool":                 {ScalarRelation: parentRel, Column: "a_bool", ValueType: cerbosent.ValueBool, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.parent.aString":               {ScalarRelation: parentRel, Column: "a_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.parent.aNumber":               {ScalarRelation: parentRel, Column: "a_number", NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.parent.aOptionalString":       {ScalarRelation: parentRel, Column: "a_optional_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.parent.inner.aBool":           {ScalarRelation: innerRel, Column: "a_bool", ValueType: cerbosent.ValueBool, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.parent.inner.aString":         {ScalarRelation: innerRel, Column: "a_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.parent.inner.aNumber":         {ScalarRelation: innerRel, Column: "a_number", NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.parent.inner.aOptionalString": {ScalarRelation: innerRel, Column: "a_optional_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},

		"request.resource.attr.peer":                       {ScalarRelation: peerRel},
		"request.resource.attr.peer.aBool":                 {ScalarRelation: peerRel, Column: "a_bool", ValueType: cerbosent.ValueBool, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.peer.aString":               {ScalarRelation: peerRel, Column: "a_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.peer.aNumber":               {ScalarRelation: peerRel, Column: "a_number", ValueType: cerbosent.ValueNumber, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.peer.aOptionalString":       {ScalarRelation: peerRel, Column: "a_optional_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.stepParent":                 {ScalarRelation: stepParentRel},
		"request.resource.attr.stepParent.aBool":           {ScalarRelation: stepParentRel, Column: "a_bool", ValueType: cerbosent.ValueBool, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.stepParent.aString":         {ScalarRelation: stepParentRel, Column: "a_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.stepParent.aNumber":         {ScalarRelation: stepParentRel, Column: "a_number", NullConvention: cerbosent.NullConventionOmitted},
		"request.resource.attr.stepParent.aOptionalString": {ScalarRelation: stepParentRel, Column: "a_optional_string", ValueType: cerbosent.ValueString, NullConvention: cerbosent.NullConventionOmitted},
	}
}

// -- the stores ---------------------------------------------------------------------------------

// store is one opened and seeded database.
type store struct {
	db     *sql.DB
	target target
}

// openStore opens tgt, creates the schema and loads the corpus dataset into it.
func openStore(t *testing.T, tgt target, corpus *Corpus) *store {
	t.Helper()

	s := &store{db: tgt.open(t), target: tgt}
	// Statement by statement rather than one multi-statement Exec: the MySQL driver rejects
	// batched DDL unless multiStatements is on, and splitting keeps every dialect on the same
	// path.
	for stmt := range strings.SplitSeq(tgt.ddl, ";") {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		_, err := s.db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, "creating %s schema", tgt.name)
	}
	s.seed(t, corpus)
	return s
}

// exec builds a statement through ent's builder so placeholders match the dialect, then runs it.
func (s *store) exec(t *testing.T, table string, columns []string, values ...any) {
	t.Helper()

	query, args := entsql.Dialect(s.target.dialect).
		Insert(table).Columns(columns...).Values(values...).Query()
	_, err := s.db.ExecContext(t.Context(), query, args...)
	require.NoError(t, err, "seeding %s", table)
}

func (s *store) seed(t *testing.T, corpus *Corpus) {
	t.Helper()

	for _, seed := range corpus.Seeds {
		derived := corpus.derived(seed)
		s.exec(t, resourceTable,
			[]string{
				"id", "a_bool", "a_string", "a_number", "a_double",
				"a_optional_string", "created_by", "scope", "created_at", "updated_at",
				"a_status", "a_uuid", "an_object_id", "a_float", "a_char", "a_letter", "a_date", "a_decimal",
			},
			seed.ID, seed.ABool, seed.AString, seed.ANumber, nullableFloat(derived.ADouble),
			nullableString(seed.AOptionalString), derived.CreatedBy,
			nullableString(derived.Scope), s.storedTimestamp(t, derived.CreatedAt),
			s.storedTimestamp(t, derived.UpdatedAt),
			nullableString(seed.AStatus), nullableString(seed.AUUID), nullableString(seed.AnObjectID),
			nullableFloat(seed.AFloat), nullableString(seed.AChar), nullableString(seed.ALetter),
			nullableString(seed.ADate), nullableFloat(seed.ADecimal))

		// The to-one chain, one owned row per level. A seed with no parent gets no row at all,
		// which is what makes the absent-parent hazard reachable through a SCALAR rather than
		// only through mainCategory's collection.
		if parentSeed := corpus.parentSeedOf(&seed); parentSeed != nil {
			s.exec(t, parentTable,
				[]string{"id", "a_bool", "a_string", "a_number", "a_optional_string", "resource_id"},
				parentID(seed), parentSeed.ABool, parentSeed.AString, parentSeed.ANumber,
				nullableString(parentSeed.AOptionalString), seed.ID)

			if inner := corpus.parentSeedOf(parentSeed); inner != nil {
				s.exec(t, innerTable,
					[]string{"id", "a_bool", "a_string", "a_number", "a_optional_string", "parent_id"},
					innerID(seed), inner.ABool, inner.AString, inner.ANumber,
					nullableString(inner.AOptionalString), parentID(seed))
			}
		}

		// Each list keeps its order in a position column, which is what `index` reads.
		for i, tag := range seed.Tags {
			s.exec(t, tagTable, []string{"tag_id", "name", "position", "resource_id"},
				tag.ID, nullableString(tag.Name), i, seed.ID)
		}
		for i, element := range seed.ANumberList {
			s.exec(t, numberElemTable, []string{"value", "position", "resource_id"}, nullableFloat(element), i, seed.ID)
		}
		for i, element := range seed.ABoolList {
			s.exec(t, boolElemTable, []string{"value", "position", "resource_id"}, nullableBool(element), i, seed.ID)
		}

		catID := categoryID(seed)
		if len(seed.SubCategoryNames) > 0 {
			s.exec(t, categoryTable, []string{"id", "name", "resource_id"}, catID, "business", seed.ID)
		}
		for i, subName := range seed.SubCategoryNames {
			subID := subCategoryID(seed, i)
			s.exec(t, subCategoryTable, []string{"id", "name", "category_id"}, subID, subName, catID)

			for j, label := range derived.Labels {
				s.exec(t, labelTable, []string{"id", "name", "sub_category_id"},
					fmt.Sprintf("%s-label%d", subID, j), nullableString(label), subID)
			}
		}
	}

	// Every resource row exists now, so a peer can name any of them.
	for _, seed := range corpus.Seeds {
		if peer := corpus.seedNamed(seed.PeerSeedID); peer != nil {
			s.update(t, seed.ID, "peer_id", peer.ID)
		}
		if step := corpus.seedNamed(seed.StepParentSeedID); step != nil {
			s.exec(t, parentTable,
				[]string{"id", "a_bool", "a_string", "a_number", "a_optional_string"},
				stepParentID(seed), step.ABool, step.AString, step.ANumber, nullableString(step.AOptionalString))
			s.update(t, seed.ID, "step_parent_id", stepParentID(seed))
		}
	}
}

// update sets one column of a resource row.
func (s *store) update(t *testing.T, id, column string, value any) {
	t.Helper()

	query, args := entsql.Dialect(s.target.dialect).
		Update(resourceTable).Set(column, value).Where(entsql.EQ("id", id)).Query()
	_, err := s.db.ExecContext(t.Context(), query, args...)
	require.NoError(t, err, "seeding %s.%s", resourceTable, column)
}

// storedTimestamp writes the derived createdAt in whatever form the dialect compares correctly.
//
// PostgreSQL has a real instant type and takes the time.Time directly. SQLite stores text and
// compares it lexicographically, so it gets the adapter's documented fixed-width layout — the same
// one the adapter binds its own timestamp parameters in.
func (s *store) storedTimestamp(t *testing.T, raw *string) any {
	t.Helper()

	if raw == nil {
		return nil
	}

	parsed, err := time.Parse(time.RFC3339Nano, *raw)
	require.NoError(t, err, "parsing derived timestamp")

	if s.target.dialect == dialect.SQLite {
		return parsed.UTC().Format(cerbosent.SQLiteTimestampLayout)
	}
	return parsed.UTC()
}

func nullableString(v *string) any {
	if v == nil {
		return nil
	}
	return *v
}

func nullableFloat(v *float64) any {
	if v == nil {
		return nil
	}
	return *v
}

// elementList maps a scalar list stored one element per row of table.
// element.ValueType declares the element type; the column and the explicit-null convention are
// the same for both lists.
func elementList(table string, element cerbosent.Entry) *cerbosent.Relation {
	element.Column = "value"
	element.NullConvention = cerbosent.NullConventionExplicit
	return &cerbosent.Relation{
		Table:        table,
		SourceColumn: "id", TargetColumn: "resource_id",
		Position: "position",
		Field:    &element,
	}
}

func nullableBool(v *bool) any {
	if v == nil {
		return nil
	}
	return *v
}

// filteredIDs translates the golden's plan for this store's dialect and executes it, returning the
// ids the predicate selects, sorted. A translation error is returned as is, so the caller can tell a
// refusal from anything else.
func (s *store) filteredIDs(ctx context.Context, mapper cerbosent.Mapper, golden Golden) ([]string, error) {
	plan, err := golden.PlanResponse(time.Now())
	if err != nil {
		return nil, err
	}
	query, args, err := s.query(mapper, plan)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("executing the translated predicate: %w\nSQL: %s", err, query)
	}
	defer rows.Close()

	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, rows.Err()
}

// query translates plan for this store's dialect into the SQL and arguments filteredIDs executes.
func (s *store) query(mapper cerbosent.Mapper, plan *responsev1.PlanResourcesResponse) (string, []any, error) {
	// Translate wraps every mapper miss in ErrUnsupported, so a resource attribute this harness
	// forgot to map would satisfy an `unsupported` ledger entry vacuously. A miss on a
	// `request.resource.*` reference is therefore a harness defect, reported as such rather than as
	// the adapter's refusal. (Lambda-local names such as `t.name` also reach the root mapper, as a
	// probe before the element scope answers them, and a `request.principal.*` reference the
	// planner left unresolved has no column to map, so only `request.resource.*` is checked.)
	var unmapped []string
	recording := cerbosent.MapperFunc(func(reference string) (cerbosent.Entry, bool) {
		entry, ok := mapper.Resolve(reference)
		if !ok && strings.HasPrefix(reference, "request.resource.") {
			unmapped = append(unmapped, reference)
		}
		return entry, ok
	})

	// Every column the dataset omits when NULL is declared NullConventionOmitted in the mapping. The
	// call-level option covers what is left, list elements and principal-side literals, which the
	// dataset sends as values; the adapter's own default is pinned in translate_test.go.
	result, err := cerbosent.Translate(plan, resourceTable, recording,
		cerbosent.WithDialect(s.target.dialect), cerbosent.WithNullRepresentation(cerbosent.NullExplicit))
	if len(unmapped) > 0 {
		return "", nil, fmt.Errorf("the harness mapping has no entry for %s (a harness defect, not a refusal)", strings.Join(unmapped, ", "))
	}
	if err != nil {
		return "", nil, err
	}
	// The outer FROM holds only the resource table — every relation is reached through a
	// correlated subquery — so an unqualified `id` is unambiguous here. The predicate is applied
	// without switching on Kind, as a caller that skips the switch would: every kind's Predicate
	// must return exactly the rows the PDP allows on its own (ADR 0011).
	selector := entsql.Dialect(s.target.dialect).Select("id").From(entsql.Table(resourceTable)).
		Where(result.Predicate)

	// Query() runs the predicate's closure — the second write pass. Translate already surfaced a
	// render error from its own probe pass, so a failure here is one only this pass can reach, and
	// the builder collects it on the selector rather than returning it. Ignoring it would execute
	// whatever partial SQL the failed pass left behind: a truncated WHERE clause still parses
	// (cerbos/query-plan-adapters#319).
	query, args := selector.Query()
	if err := selector.Err(); err != nil {
		return "", nil, fmt.Errorf("building the translated query: %w\nSQL: %s", err, query)
	}
	return query, args, nil
}

// fitness checks two properties "refuse, never best-effort" rests on, without running a query
// (conformance/README.md, "The harness contract"): translating the plan twice gives the same SQL
// and arguments, and the plan with any one operator renamed to one the adapter cannot know is
// refused.
const plainMacroCase = "collection/exists/object-field-in-literal-list"

func (s *store) fitness(t *testing.T, mapper cerbosent.Mapper, golden Golden) {
	t.Helper()
	plan, err := golden.PlanResponse(time.Now())
	require.NoError(t, err)

	if !readsClock(plan.GetFilter().GetCondition()) {
		first, firstArgs, firstErr := s.query(mapper, plan)
		second, secondArgs, secondErr := s.query(mapper, plan)
		require.Equal(t, firstErr, secondErr, "translating the same plan twice failed differently")
		require.Equal(t, first, second, "translating the same plan twice gave different SQL")
		require.Equal(t, firstArgs, secondArgs, "translating the same plan twice gave different arguments")
	}

	if golden.ID == plainMacroCase {
		query, _, err := s.query(mapper, plan)
		require.NoError(t, err)
		// The outer query and the macro's one subquery.
		require.Equal(t, 2, strings.Count(strings.ToUpper(query), "SELECT"),
			"a macro whose body cannot be NULL looks for no erroring element\nSQL: %s", query)
	}

	for _, mutant := range operatorMutants(plan) {
		query, _, err := s.query(mapper, mutant)
		require.ErrorIs(t, err, cerbosent.ErrUnsupported,
			"an operator the adapter cannot know must be refused, not translated\nplan: %v\nSQL: %s", mutant.GetFilter(), query)
	}
}

// -- the suite ----------------------------------------------------------------------------------

func TestAdversarialConformance(t *testing.T) {
	// Both ways of mapping are replayed against every store: written out by hand, and read from
	// the ent schema by Schema.Mapper. Each writes its own fuzz results: <store> for the declared
	// mapper, <store>+schema for the inferred one.
	mappers := []struct {
		mapper cerbosent.Mapper
		name   string
		leg    string
	}{{declaredMapper(), "declared", ""}, {inferredMapper(t), "inferred", "+schema"}}

	for _, tgt := range targets() {
		t.Run(tgt.name, func(t *testing.T) {
			corpus := loadCorpus(t, tgt.name)
			s := openStore(t, tgt, corpus)
			for _, m := range mappers {
				t.Run(m.name, func(t *testing.T) { s.replay(t, corpus, m.mapper, tgt.name+m.leg) })
			}
		})
	}
}

// replay runs every golden of the corpus through mapper against the store.
func (s *store) replay(t *testing.T, corpus *Corpus, mapper cerbosent.Mapper, leg string) {
	t.Helper()
	var fuzzResults []FuzzVerdict
	defer func() { writeFuzzResults(t, "ent", leg, fuzzResults) }()
	for _, tag := range corpus.Tags {
		t.Run(tag, func(t *testing.T) {
			// passed[tier] and total[tier] feed the summary logged at the end.
			passed, total := map[string]int{}, map[string]int{}
			for _, golden := range corpus.Goldens[tag] {
				total[golden.Tier]++
				entry, listed := corpus.Ledger[golden.ID]
				listed = listed && entry.AppliesTo(tag)

				ok := t.Run(golden.ID, func(t *testing.T) {
					if golden.Skipped() {
						t.Skip("plannerDivergence: the recorded plan and check() disagree under this PDP")
					}
					ids, err := s.filteredIDs(t.Context(), mapper, golden)
					if fuzzDir != "" {
						v := fuzzVerdict(golden, ids, err, cerbosent.ErrUnsupported)
						fuzzResults = append(fuzzResults, v)
						require.True(t, v.OK(), "%+v", v)
						return
					}
					switch {
					case !listed:
						require.NoError(t, err)
						require.Equal(t, sortedCopy(golden.Allowed), ids)
					case entry.Status == "unsupported":
						require.ErrorIs(t, err, cerbosent.ErrUnsupported,
							"ledger says unsupported (%s): translation must refuse", entry.Reason)
					default: // divergent
						require.NoError(t, err)
						require.NotEqual(t, sortedCopy(golden.Allowed), ids,
							"ledger says divergent (%s), but the result matches: remove the entry", entry.Issue)
					}
					s.fitness(t, mapper, golden)
				})
				if ok && !listed && !golden.Skipped() {
					passed[golden.Tier]++
				}
			}
			for _, tier := range []string{"core", "extended", "adversarial"} {
				t.Logf("%s, PDP %s, %s: %d / %d passed", leg, tag, tier, passed[tier], total[tier])
			}
		})
	}
}

func sortedCopy(ids []string) []string {
	out := append([]string{}, ids...)
	slices.Sort(out)
	return out
}
