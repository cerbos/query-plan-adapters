// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

package cerbospgx_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	responsev1 "github.com/cerbos/cerbos/api/genpb/cerbos/response/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	cerbospgx "github.com/cerbos/query-plan-adapters/pgx"
)

// Conformance suite (../conformance/README.md, "The harness contract").
//
// The corpus dataset is seeded into a real PostgreSQL. Then, for each pinned PDP and each golden
// file, the recorded plan is translated by this adapter and executed, and the returned ids are
// compared with the check() decisions recorded next to it. conformance-ledger.json lists the cases
// this adapter cannot pass. No PDP is started: its answers are recorded. This file owns only the
// PostgreSQL half — the schema, the mapping and the seeding; corpus_test.go reads the corpus.

// The database container image lives in a file because example/run.sh needs the same reference
// and cannot read a Go constant.
const postgresImageFile = "POSTGRES_IMAGE"

func postgresImage(tb testing.TB) string {
	tb.Helper()

	ref, err := os.ReadFile(postgresImageFile)
	if err != nil {
		tb.Fatalf("reading %s: %v", postgresImageFile, err)
	}
	return strings.TrimSpace(string(ref))
}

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

const schemaDDL = `
CREATE TYPE adversarial_status AS ENUM ('published', 'draft', 'archived');

CREATE TABLE adversarial_resource (
	id                 text PRIMARY KEY,
	a_bool             boolean,
	a_string           text,
	a_number           bigint,
	a_double           double precision,
	a_optional_string  text,
	obj_a_string       text,
	created_by         text             NOT NULL,
	scope              text,
	created_at         timestamptz,
	updated_at         timestamptz,
	peer_id            text REFERENCES adversarial_resource(id),
	a_status           adversarial_status,
	a_uuid             uuid,
	an_object_id       text,
	a_float            real,
	a_char             char(5),
	a_letter           char(1),
	a_date             date,
	a_decimal          numeric(12, 2)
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
	id                 text    PRIMARY KEY,
	a_bool             boolean,
	a_string           text,
	a_number           bigint,
	a_optional_string  text,
	resource_id        text    UNIQUE REFERENCES adversarial_resource(id)
);

ALTER TABLE adversarial_resource ADD COLUMN step_parent_id text REFERENCES adversarial_parent(id);

CREATE TABLE adversarial_inner (
	id                 text    PRIMARY KEY,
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

// mapper wires the corpus's attribute references onto the schema above.
//
// `owner` and `tagNames` deliberately alias columns that `aOptionalString` and `tags[].name`
// already cover: the corpus sends those two as EXPLICIT nulls while the originals are omitted when
// NULL, and CEL membership distinguishes null from missing. Mapping both is what lets a single
// schema exercise both conventions.
func buildMapper() cerbospgx.Mapper {
	tagFields := map[string]cerbospgx.Entry{
		"id": {Column: "tag_id", ValueType: cerbospgx.ValueString},
		// Declared, like every other string column: `t.name == 0` is false in CEL, and an
		// undeclared column hands the number to PostgreSQL, which has no text = double precision
		// and fails to execute.
		"name": {Column: "name", ValueType: cerbospgx.ValueString},
	}
	tags := &cerbospgx.Relation{
		Table:        tagTable,
		SourceColumn: "id", TargetColumn: "resource_id",
		Position: "position",
		Field:    &cerbospgx.Entry{Column: "name", ValueType: cerbospgx.ValueString},
		Fields:   tagFields,
	}

	tagNames := *tags
	tagNames.Field = &cerbospgx.Entry{Column: "name", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionExplicit}

	labels := &cerbospgx.Relation{
		Table:        labelTable,
		SourceColumn: "id", TargetColumn: "sub_category_id",
		Field:  &cerbospgx.Entry{Column: "name", ValueType: cerbospgx.ValueString},
		Fields: map[string]cerbospgx.Entry{"name": {Column: "name", ValueType: cerbospgx.ValueString}},
	}

	subCategories := &cerbospgx.Relation{
		Table:        subCategoryTable,
		SourceColumn: "id", TargetColumn: "category_id",
		Field: &cerbospgx.Entry{Column: "name", ValueType: cerbospgx.ValueString},
		Fields: map[string]cerbospgx.Entry{
			"name":   {Column: "name", ValueType: cerbospgx.ValueString},
			"labels": {Relation: labels},
		},
	}

	categories := &cerbospgx.Relation{
		Table:        categoryTable,
		SourceColumn: "id", TargetColumn: "resource_id",
		Fields: map[string]cerbospgx.Entry{
			"name":          {Column: "name", ValueType: cerbospgx.ValueString, NotNull: true},
			"subCategories": {Relation: subCategories},
		},
	}

	// mainCategory.* flattens the two-hop chain from the root: the subquery joins through the
	// intermediate category table while only the resource row correlates outwards.
	mainChain := []cerbospgx.Hop{{
		Table: categoryTable, ChildColumn: "category_id", JoinColumn: "id",
	}}
	mainSub := &cerbospgx.Relation{
		Table:        subCategoryTable,
		Via:          mainChain,
		SourceColumn: "id", TargetColumn: "resource_id",
		Field: &cerbospgx.Entry{Column: "name", ValueType: cerbospgx.ValueString},
		Fields: map[string]cerbospgx.Entry{
			"name":   {Column: "name", ValueType: cerbospgx.ValueString},
			"labels": {Relation: labels},
		},
	}

	// The two levels of the corpus's real to-one chain. The resource owns at most one parent
	// (`resource_id` is UNIQUE) and a parent at most one inner (`parent_id` is UNIQUE), so each
	// correlation matches at most one row.
	parentRel := &cerbospgx.Relation{
		Table:        parentTable,
		SourceColumn: "id", TargetColumn: "resource_id",
	}
	innerRel := &cerbospgx.Relation{
		Table:        innerTable,
		Via:          []cerbospgx.Hop{{Table: parentTable, ChildColumn: "parent_id", JoinColumn: "id"}},
		SourceColumn: "id", TargetColumn: "resource_id",
	}
	// peer is a foreign key from the resource table to itself; stepParent a second relation into
	// the parent table, held on the resource row. Their string hops are declared, so a comparison
	// between two of them is byte-exact under any collation.
	mainCategoryRel := &cerbospgx.Relation{
		Table:        categoryTable,
		SourceColumn: "id", TargetColumn: "resource_id",
	}
	peerRel := &cerbospgx.Relation{
		Table:        resourceTable,
		SourceColumn: "peer_id", TargetColumn: "id",
	}
	stepParentRel := &cerbospgx.Relation{
		Table:        parentTable,
		SourceColumn: "step_parent_id", TargetColumn: "id",
	}

	return cerbospgx.MapperMap{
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
		"request.resource.attr.aBool": {Column: "a_bool", ValueType: cerbospgx.ValueBool, NullConvention: cerbospgx.NullConventionOmitted},
		// Declared string so CEL's `+` between two columns resolves to concatenation:
		// the operator is overloaded and the plan carries no operand types, so an
		// undeclared pair fails closed rather than emitting a numeric `+`.
		"request.resource.attr.aString":         {Column: "a_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.aNumber":         {Column: "a_number", ValueType: cerbospgx.ValueNumber, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.aDouble":         {Column: "a_double", ValueType: cerbospgx.ValueNumber, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.aOptionalString": {Column: "a_optional_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.createdBy":       {Column: "created_by"},
		// `owner` and `coOwner` alias columns that `aOptionalString` and `scope` also map, under
		// the OTHER null convention: the corpus sends a real null attribute for them rather than
		// omitting it. Declaring that here is what makes the equality family definite for these
		// two attributes and leaves it untouched for every other mapping.
		"request.resource.attr.owner":     {Column: "a_optional_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionExplicit},
		"request.resource.attr.coOwner":   {Column: "scope", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionExplicit},
		"request.resource.attr.scope":     {Column: "scope", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.createdAt": {Column: "created_at", ValueType: cerbospgx.ValueTimestamp, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.updatedAt": {Column: "updated_at", ValueType: cerbospgx.ValueTimestamp, NullConvention: cerbospgx.NullConventionOmitted},
		// obj.inner is not a real nested column — it mirrors aString, the same trick the
		// other harnesses use for the `obj.inner` cases.
		"request.resource.attr.obj.inner": {Column: "a_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		// The typed columns (conformance/README.md, "Typed columns"). anObjectId is text here.
		"request.resource.attr.aStatus":    {Column: "a_status", ValueType: cerbospgx.ValueEnum, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.aUuid":      {Column: "a_uuid", ValueType: cerbospgx.ValueUUID, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.anObjectId": {Column: "an_object_id", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.aFloat":     {Column: "a_float", ValueType: cerbospgx.ValueFloat, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.aChar":      {Column: "a_char", ValueType: cerbospgx.ValueChar, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.aLetter":    {Column: "a_letter", ValueType: cerbospgx.ValueChar, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.aDate":      {Column: "a_date", ValueType: cerbospgx.ValueDate, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.aDecimal":   {Column: "a_decimal", ValueType: cerbospgx.ValueNumber, NullConvention: cerbospgx.NullConventionOmitted},
		// A key no row carries.
		"request.resource.attr.obj.aString": {Column: "obj_a_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},

		"request.resource.attr.tags":     {Relation: tags},
		"request.resource.attr.tagNames": {Relation: &tagNames},

		"request.resource.attr.categories": {Relation: categories},
		// A field of the list itself, which CEL cannot read: mapped to the relation, which the
		// adapter refuses in scalar position.
		"request.resource.attr.categories.name": {Relation: categories},
		// One category per resource, holding every subcategory, is mainCategory.
		"request.resource.attr.mainCategory.name": {ScalarRelation: mainCategoryRel, Column: "name", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},

		// The two homogeneous scalar lists, one element per row of a related table, the way
		// tagNames is stored. Declaring the element's type is what lets a literal of another
		// type (`"2" in aNumberList`) be answered false as CEL answers it, rather than handed to
		// PostgreSQL, which reads an untyped '2' as the column's type and matches it.
		"request.resource.attr.aNumberList": {Relation: elementList(numberElemTable, cerbospgx.Entry{ValueType: cerbospgx.ValueNumber})},
		"request.resource.attr.aBoolList":   {Relation: elementList(boolElemTable, cerbospgx.Entry{ValueType: cerbospgx.ValueBool})},

		"request.resource.attr.mainCategory.subCategories": {Relation: mainSub},
		"request.resource.attr.mainCategory.subNames":      {Relation: mainSub},

		// The corpus's one REAL to-one chain (the `relation/*` cases). `ScalarRelation` reads one
		// column of the joined row as a correlated scalar subquery; both levels' foreign keys are
		// UNIQUE, which is the to-ONE claim the field's doc comment says the caller is making.
		// `parent.inner` reaches two tables out, so it names the inner table and joins THROUGH
		// the parent with a Hop — the same Via vocabulary mainCategory.subCategories uses.
		// A hop's NULL column, like an absent level, is omitted from the resource, so every hop
		// is declared NullConventionOmitted.
		// The two aBool hops are declared boolean, like the root aBool, because that is what they
		// hold, so string() over one takes the vendored translator's CASE, as it does on ent.
		// `parent` itself is the to-one hop, not a column: a CEL map whose keys are the joined
		// row's non-NULL columns. Declared so a macro over it (`collection/exists/map-keys`) meets
		// the translator's own refusal rather than a harness defect.
		"request.resource.attr.parent":                       {ScalarRelation: parentRel},
		"request.resource.attr.parent.inner":                 {ScalarRelation: innerRel},
		"request.resource.attr.parent.aBool":                 {ScalarRelation: parentRel, Column: "a_bool", ValueType: cerbospgx.ValueBool, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.parent.aString":               {ScalarRelation: parentRel, Column: "a_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.parent.aNumber":               {ScalarRelation: parentRel, Column: "a_number", NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.parent.aOptionalString":       {ScalarRelation: parentRel, Column: "a_optional_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.parent.inner.aBool":           {ScalarRelation: innerRel, Column: "a_bool", ValueType: cerbospgx.ValueBool, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.parent.inner.aString":         {ScalarRelation: innerRel, Column: "a_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.parent.inner.aNumber":         {ScalarRelation: innerRel, Column: "a_number", NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.parent.inner.aOptionalString": {ScalarRelation: innerRel, Column: "a_optional_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},

		"request.resource.attr.peer":                       {ScalarRelation: peerRel},
		"request.resource.attr.peer.aBool":                 {ScalarRelation: peerRel, Column: "a_bool", ValueType: cerbospgx.ValueBool, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.peer.aString":               {ScalarRelation: peerRel, Column: "a_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.peer.aNumber":               {ScalarRelation: peerRel, Column: "a_number", ValueType: cerbospgx.ValueNumber, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.peer.aOptionalString":       {ScalarRelation: peerRel, Column: "a_optional_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.stepParent":                 {ScalarRelation: stepParentRel},
		"request.resource.attr.stepParent.aBool":           {ScalarRelation: stepParentRel, Column: "a_bool", ValueType: cerbospgx.ValueBool, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.stepParent.aString":         {ScalarRelation: stepParentRel, Column: "a_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.stepParent.aNumber":         {ScalarRelation: stepParentRel, Column: "a_number", NullConvention: cerbospgx.NullConventionOmitted},
		"request.resource.attr.stepParent.aOptionalString": {ScalarRelation: stepParentRel, Column: "a_optional_string", ValueType: cerbospgx.ValueString, NullConvention: cerbospgx.NullConventionOmitted},
	}
}

// -- the store ----------------------------------------------------------------------------------

// postgresInitdbArgs initialises the PostgreSQL leg under ICU's linguistic en-US order, as a
// managed service's default does, so the corpus proves the adapter orders strings by code point
// itself (#489). ADAPTER_TEST_POSTGRES_INITDB_ARGS overrides it.
func postgresInitdbArgs() string {
	if args, ok := os.LookupEnv("ADAPTER_TEST_POSTGRES_INITDB_ARGS"); ok {
		return args
	}
	return "--locale-provider=icu --icu-locale=en-US"
}

func startPostgres(t *testing.T, corpus *Corpus) *pgxpool.Pool {
	t.Helper()
	ctx := t.Context()

	container, err := postgres.Run(ctx,
		postgresImage(t),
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

	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	_, err = pool.Exec(ctx, schemaDDL)
	require.NoError(t, err, "creating schema")
	seedDatabase(t, ctx, pool, corpus)
	return pool
}

// elementList maps a scalar list stored one element per row of table. element.ValueType declares
// the element type; the column and the explicit-null convention are the same for both lists.
func elementList(table string, element cerbospgx.Entry) *cerbospgx.Relation {
	element.Column = "value"
	element.NullConvention = cerbospgx.NullConventionExplicit
	return &cerbospgx.Relation{
		Table:        table,
		SourceColumn: "id", TargetColumn: "resource_id",
		Position: "position",
		Field:    &element,
	}
}

func seedDatabase(t *testing.T, ctx context.Context, pool *pgxpool.Pool, corpus *Corpus) {
	t.Helper()

	for _, seed := range corpus.Seeds {
		var created *time.Time
		if raw := corpus.derived(seed).CreatedAt; raw != nil {
			parsed, err := time.Parse(time.RFC3339Nano, *raw)
			require.NoError(t, err, "parsing derived createdAt for %s", seed.ID)
			created = &parsed
		}

		var updated *time.Time
		if raw := corpus.derived(seed).UpdatedAt; raw != nil {
			parsed, err := time.Parse(time.RFC3339Nano, *raw)
			require.NoError(t, err, "parsing derived updatedAt for %s", seed.ID)
			updated = &parsed
		}

		_, err := pool.Exec(ctx, `
			INSERT INTO adversarial_resource
				(id, a_bool, a_string, a_number, a_double, a_optional_string, created_by, scope, created_at, updated_at,
				 a_status, a_uuid, an_object_id, a_float, a_char, a_letter, a_date, a_decimal)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::text::adversarial_status,$12::text::uuid,$13,$14::float4,$15,$16,$17::text::date,$18::numeric)`,
			seed.ID, seed.ABool, seed.AString, seed.ANumber, corpus.derived(seed).ADouble,
			seed.AOptionalString, corpus.derived(seed).CreatedBy, corpus.derived(seed).Scope, created, updated,
			seed.AStatus, seed.AUUID, seed.AnObjectID, seed.AFloat, seed.AChar, seed.ALetter, seed.ADate, seed.ADecimal)
		require.NoError(t, err, "seeding resource %s", seed.ID)

		// The to-one chain, one owned row per level. A seed with no parent gets no row at all,
		// which is what makes the absent-parent hazard reachable through a SCALAR rather than
		// only through mainCategory's collection.
		if parentSeed := corpus.parentSeedOf(&seed); parentSeed != nil {
			_, err := pool.Exec(ctx, `
				INSERT INTO adversarial_parent
					(id, a_bool, a_string, a_number, a_optional_string, resource_id)
				VALUES ($1,$2,$3,$4,$5,$6)`,
				parentID(seed), parentSeed.ABool, parentSeed.AString, parentSeed.ANumber,
				parentSeed.AOptionalString, seed.ID)
			require.NoError(t, err, "seeding parent for %s", seed.ID)

			if inner := corpus.parentSeedOf(parentSeed); inner != nil {
				_, err := pool.Exec(ctx, `
					INSERT INTO adversarial_inner
						(id, a_bool, a_string, a_number, a_optional_string, parent_id)
					VALUES ($1,$2,$3,$4,$5,$6)`,
					innerID(seed), inner.ABool, inner.AString, inner.ANumber,
					inner.AOptionalString, parentID(seed))
				require.NoError(t, err, "seeding inner for %s", seed.ID)
			}
		}

		// Each list keeps its order in a position column, which is what `index` reads.
		for i, tag := range seed.Tags {
			_, err := pool.Exec(ctx,
				`INSERT INTO adversarial_tag (tag_id, name, position, resource_id) VALUES ($1,$2,$3,$4)`,
				tag.ID, tag.Name, i, seed.ID)
			require.NoError(t, err, "seeding tag %s", tag.ID)
		}

		for i, element := range seed.ANumberList {
			_, err := pool.Exec(ctx,
				`INSERT INTO adversarial_number_elem (value, position, resource_id) VALUES ($1,$2,$3)`, element, i, seed.ID)
			require.NoError(t, err, "seeding aNumberList for %s", seed.ID)
		}
		for i, element := range seed.ABoolList {
			_, err := pool.Exec(ctx,
				`INSERT INTO adversarial_bool_elem (value, position, resource_id) VALUES ($1,$2,$3)`, element, i, seed.ID)
			require.NoError(t, err, "seeding aBoolList for %s", seed.ID)
		}

		catID := categoryID(seed)
		if len(seed.SubCategoryNames) > 0 {
			_, err := pool.Exec(ctx,
				`INSERT INTO adversarial_category (id, name, resource_id) VALUES ($1,$2,$3)`,
				catID, "business", seed.ID)
			require.NoError(t, err, "seeding category %s", catID)
		}
		for i, subName := range seed.SubCategoryNames {
			subID := subCategoryID(seed, i)

			_, err := pool.Exec(ctx,
				`INSERT INTO adversarial_sub_category (id, name, category_id) VALUES ($1,$2,$3)`,
				subID, subName, catID)
			require.NoError(t, err, "seeding sub-category %s", subID)

			for j, label := range corpus.derived(seed).Labels {
				_, err := pool.Exec(ctx,
					`INSERT INTO adversarial_label (id, name, sub_category_id) VALUES ($1,$2,$3)`,
					fmt.Sprintf("%s-label%d", subID, j), label, subID)
				require.NoError(t, err, "seeding label for %s", subID)
			}
		}
	}

	// Every resource row exists now, so a peer can name any of them.
	for _, seed := range corpus.Seeds {
		if peer := corpus.seedNamed(seed.PeerSeedID); peer != nil {
			_, err := pool.Exec(ctx, `UPDATE adversarial_resource SET peer_id = $1 WHERE id = $2`, peer.ID, seed.ID)
			require.NoError(t, err, "seeding peer for %s", seed.ID)
		}
		if step := corpus.seedNamed(seed.StepParentSeedID); step != nil {
			_, err := pool.Exec(ctx, `
				INSERT INTO adversarial_parent (id, a_bool, a_string, a_number, a_optional_string)
				VALUES ($1,$2,$3,$4,$5)`,
				stepParentID(seed), step.ABool, step.AString, step.ANumber, step.AOptionalString)
			require.NoError(t, err, "seeding stepParent for %s", seed.ID)
			_, err = pool.Exec(ctx, `UPDATE adversarial_resource SET step_parent_id = $1 WHERE id = $2`, stepParentID(seed), seed.ID)
			require.NoError(t, err, "seeding stepParent for %s", seed.ID)
		}
	}
}

// filteredIDs translates plan and executes it, returning the ids the filter selects, sorted. A
// translation error is returned as is, so the caller can tell a refusal from anything else.
func filteredIDs(ctx context.Context, pool *pgxpool.Pool, mapper cerbospgx.Mapper, golden Golden) ([]string, error) {
	plan, err := golden.PlanResponse(time.Now())
	if err != nil {
		return nil, err
	}
	result, err := translateGolden(mapper, plan)
	if err != nil {
		return nil, err
	}

	// Spliced without switching on Kind, as a caller that skips the switch would: every kind's
	// Where must return exactly the rows the PDP allows on its own (ADR 0011).
	query := `SELECT id FROM ` + resourceTable + " WHERE " + result.Where
	ids, err := selectIDs(ctx, pool, query, result.Args)
	if err != nil {
		return nil, err
	}

	if err := checkSelfDelimiting(ctx, pool, result); err != nil {
		return nil, err
	}

	// A caller predicate that selects every row, with a top-level OR and two arguments ahead of the
	// fragment's: AppendTo must keep both its precedence and the fragment's numbering.
	where, args := result.AppendTo(`"id" <> $1 OR $2`, []any{"", false})
	composed, err := selectIDs(ctx, pool, `SELECT id FROM `+resourceTable+" WHERE "+where, args)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(composed, ids) {
		return nil, fmt.Errorf("composing with AppendTo returned %v where Where alone returned %v\nSQL: %s", composed, ids, where)
	}
	return ids, nil
}

// translateGolden translates plan into the fragment filteredIDs executes.
func translateGolden(mapper cerbospgx.Mapper, plan *responsev1.PlanResourcesResponse) (cerbospgx.Result, error) {
	// Translate wraps every mapper miss in ErrUnsupported, so a resource attribute this harness
	// forgot to map would satisfy an `unsupported` ledger entry vacuously. A miss on a
	// `request.resource.*` reference is therefore a harness defect, reported as such rather than as
	// the adapter's refusal. (Lambda-local names such as `t.name` also reach the root mapper, as a
	// probe before the element scope answers them, and a `request.principal.*` reference the
	// planner left unresolved has no column to map, so only `request.resource.*` is checked.)
	var unmapped []string
	recording := cerbospgx.MapperFunc(func(reference string) (cerbospgx.Entry, bool) {
		entry, ok := mapper.Resolve(reference)
		if !ok && strings.HasPrefix(reference, "request.resource.") {
			unmapped = append(unmapped, reference)
		}
		return entry, ok
	})

	// Every column the dataset omits when NULL is declared NullConventionOmitted in the mapping. The
	// call-level option covers what is left, list elements and principal-side literals, which the
	// dataset sends as values; the adapter's own default is pinned in translate_test.go.
	result, err := cerbospgx.Translate(plan, resourceTable, recording,
		cerbospgx.WithNullRepresentation(cerbospgx.NullExplicit))
	if len(unmapped) > 0 {
		return cerbospgx.Result{}, fmt.Errorf("the harness mapping has no entry for %s (a harness defect, not a refusal)", strings.Join(unmapped, ", "))
	}
	return result, err
}

// fitness checks two properties "refuse, never best-effort" rests on, without running a query
// (conformance/README.md, "The harness contract"): translating the plan twice gives the same SQL
// and arguments, and the plan with any one operator renamed to one the adapter cannot know is
// refused.
const plainMacroCase = "collection/exists/object-field-in-literal-list"

func fitness(t *testing.T, mapper cerbospgx.Mapper, golden Golden) {
	t.Helper()
	plan, err := golden.PlanResponse(time.Now())
	require.NoError(t, err)

	if !readsClock(plan.GetFilter().GetCondition()) {
		first, firstErr := translateGolden(mapper, plan)
		second, secondErr := translateGolden(mapper, plan)
		require.Equal(t, firstErr, secondErr, "translating the same plan twice failed differently")
		require.Equal(t, first.Where, second.Where, "translating the same plan twice gave different SQL")
		require.Equal(t, first.Args, second.Args, "translating the same plan twice gave different arguments")
	}

	if golden.ID == plainMacroCase {
		result, err := translateGolden(mapper, plan)
		require.NoError(t, err)
		require.Equal(t, 1, strings.Count(strings.ToUpper(result.Where), "SELECT"),
			"a macro whose body cannot be NULL looks for no erroring element\nSQL: %s", result.Where)
	}

	for _, mutant := range operatorMutants(plan) {
		result, err := translateGolden(mapper, mutant)
		require.ErrorIs(t, err, cerbospgx.ErrUnsupported,
			"an operator the adapter cannot know must be refused, not translated\nplan: %v\nSQL: %s", mutant.GetFilter(), result.Where)
	}
}

// selfDelimitingContexts splice Where where an unparenthesised top-level AND, OR, NOT or comparison
// would bind differently than the whole fragment.
var selfDelimitingContexts = []string{"NOT %s", "FALSE AND %s", "%s AND FALSE", "FALSE = %s", "%s IS NOT TRUE"}

// checkSelfDelimiting guards Result's contract that Where needs no parentheses of its own: each
// context must select the same rows spliced as it does with Where parenthesised.
func checkSelfDelimiting(ctx context.Context, pool *pgxpool.Pool, result cerbospgx.Result) error {
	differs := make([]string, len(selfDelimitingContexts))
	for i, c := range selfDelimitingContexts {
		spliced := fmt.Sprintf(c, result.Where)
		wrapped := fmt.Sprintf(c, "("+result.Where+")")
		differs[i] = "((" + spliced + ") IS DISTINCT FROM (" + wrapped + "))"
	}
	query := `SELECT id FROM ` + resourceTable + " WHERE " + strings.Join(differs, " OR ")
	ids, err := selectIDs(ctx, pool, query, result.Args)
	if err != nil {
		return err
	}
	if len(ids) > 0 {
		return fmt.Errorf("the fragment is not self-delimiting: rows %v change when it is parenthesised\nSQL: %s", ids, query)
	}
	return nil
}

func selectIDs(ctx context.Context, pool *pgxpool.Pool, query string, args []any) ([]string, error) {
	rows, err := pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("executing the translated filter: %w\nSQL: %s", err, query)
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

// -- the suite ----------------------------------------------------------------------------------

func TestAdversarialConformance(t *testing.T) {
	corpus := loadCorpus(t, "postgres")
	pool := startPostgres(t, corpus)
	mapper := buildMapper()
	require.NoError(t, cerbospgx.CheckColumns(t.Context(), pool, resourceTable, mapper.(cerbospgx.MapperMap)))
	var fuzzResults []FuzzVerdict
	defer func() { writeFuzzResults(t, "pgx", "postgres", fuzzResults) }()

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
					ids, err := filteredIDs(t.Context(), pool, mapper, golden)
					if fuzzDir != "" {
						v := fuzzVerdict(golden, ids, err, cerbospgx.ErrUnsupported)
						fuzzResults = append(fuzzResults, v)
						require.True(t, v.OK(), "%+v", v)
						return
					}
					switch {
					case !listed:
						require.NoError(t, err)
						require.Equal(t, sortedCopy(golden.Allowed), ids)
					case entry.Status == "unsupported":
						require.ErrorIs(t, err, cerbospgx.ErrUnsupported,
							"ledger says unsupported (%s): translation must refuse", entry.Reason)
					default: // divergent
						require.NoError(t, err)
						require.NotEqual(t, sortedCopy(golden.Allowed), ids,
							"ledger says divergent (%s), but the result matches: remove the entry", entry.Issue)
					}
					fitness(t, mapper, golden)
				})
				if ok && !listed && !golden.Skipped() {
					passed[golden.Tier]++
				}
			}
			for _, tier := range []string{"core", "extended", "adversarial"} {
				t.Logf("PDP %s, %s: %d / %d passed", tag, tier, passed[tier], total[tier])
			}
		})
	}
}

func sortedCopy(ids []string) []string {
	out := append([]string{}, ids...)
	slices.Sort(out)
	return out
}
