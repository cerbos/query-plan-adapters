package dev.cerbos.queryplan.exposed

import org.jetbrains.exposed.v1.core.Column
import org.jetbrains.exposed.v1.core.Table
import org.jetbrains.exposed.v1.core.java.javaUUID
import org.jetbrains.exposed.v1.javatime.date
import org.jetbrains.exposed.v1.javatime.timestamp

/**
 * The relational shape the shared `../conformance/` corpus is persisted into, and the mapping the
 * corpus is read back through.
 *
 * Every relation key is a single-column `references(...)`, and every to-one key carries a unique
 * index, so [MAPPING] declares no cardinality: `relation(...)` infers it from that schema, and the
 * key too except where two foreign keys link the same tables (`relation(via = ...)`). [DECLARED_MAPPING] states them by hand. There is no DAO layer: an association the ORM filters would carry predicates the
 * correlated subquery cannot see, the class-1 mapping hazard `conformance/README.md` describes.
 *
 * Both the mapping and the tables live in one file on purpose: the adapter resolves a reference
 * onto a COLUMN, so which column a reference names and which table owns it are one statement. The
 * conformance harness executes the predicates this mapping produces, and the translator unit test
 * pins the SQL they render to — two statements about one query, which they only are while both are
 * built from here.
 */

// -- tables ------------------------------------------------------------------------------------

/**
 * The resource rows. Every nullable column is nullable BECAUSE the corpus discriminates on it: a
 * NULL `a_bool`, `a_string`, `a_number`, `a_optional_string`, `scope`, `a_double`, `created_at` or
 * `updated_at` is a missing attribute on the check side, so both the predicate and its negation must
 * exclude the row.
 */
internal object Resources : Table("adversarial_resources") {
    val id = varchar("id", 64)
    val aBool = bool("a_bool").nullable()
    val aString = varchar("a_string", 255).nullable()
    val aNumber = integer("a_number").nullable()
    val aDouble = double("a_double").nullable()
    val aOptionalString = varchar("a_optional_string", 255).nullable()
    val createdBy = varchar("created_by", 64)
    val scope = varchar("scope", 255).nullable()
    val createdAt = timestamp("created_at").nullable()
    val updatedAt = timestamp("updated_at").nullable()
    val peerId = varchar("peer_id", 64).references(id).nullable()

    // The typed columns of conformance/README.md, "Typed columns".
    val aStatus = customEnumeration(
        "a_status",
        STATUS_SQL_TYPE,
        { value -> Status.entries.first { it.value == value.toString() } },
        { status -> if (TestStore.selected() == "postgres") status.pgObject() else status.value },
    ).nullable()
    val aUuid = javaUUID("a_uuid").nullable()
    val anObjectId = varchar("an_object_id", 24).nullable()
    val aFloat = float("a_float").nullable()
    val aChar = char("a_char", 5).nullable()
    val aLetter = char("a_letter").nullable()
    val aDate = date("a_date").nullable()
    val aDecimal = decimal("a_decimal", 12, 2).nullable()
    override val primaryKey = PrimaryKey(id)
}

/** A native enum whose member names differ from the values the application sends. */
internal enum class Status(val value: String) {
    PUBLISHED("published"),
    DRAFT("draft"),
    ARCHIVED("archived"),
    ;

    /** A `PGobject` typed as the native enum; the driver is on the test runtime classpath only. */
    fun pgObject(): Any = Class.forName("org.postgresql.util.PGobject").getConstructor().newInstance().also {
        it.javaClass.getMethod("setType", String::class.java).invoke(it, STATUS_PG_TYPE)
        it.javaClass.getMethod("setValue", String::class.java).invoke(it, value)
    }
}

internal const val STATUS_PG_TYPE: String = "a_status_t"

private val STATUS_SQL_TYPE: String = when (TestStore.selected()) {
    "postgres" -> STATUS_PG_TYPE
    "sqlite" -> "TEXT"
    else -> "ENUM('published', 'draft', 'archived')"
}

/**
 * The first hop of the corpus's one REAL to-one chain (`conformance/README.md`, "The real to-one
 * relation"). `resource_id` carries a UNIQUE index rather than merely being documented as unique:
 * nothing else makes the database enforce the single row a to-one mapping promises, and a
 * multi-row correlated scalar subquery errors on PostgreSQL, MySQL and H2 but silently takes the
 * first row on SQLite.
 */
internal object Parents : Table("adversarial_parents") {
    val id = varchar("id", 64)
    val aBool = bool("a_bool").nullable()
    val aString = varchar("a_string", 255).nullable()
    val aNumber = integer("a_number").nullable()
    val aOptionalString = varchar("a_optional_string", 255).nullable()
    val resourceId = varchar("resource_id", 64).references(Resources.id).uniqueIndex().nullable()

    /** `stepParent`: a second to-one relation into this table, on rows of its own. */
    val stepResourceId = varchar("step_resource_id", 64).references(Resources.id).uniqueIndex().nullable()
    override val primaryKey = PrimaryKey(id)
}

/** The second hop of the chain. It is cut here: there is no `parent.inner.inner`. */
internal object Inners : Table("adversarial_inners") {
    val id = varchar("id", 64)
    val aBool = bool("a_bool").nullable()
    val aString = varchar("a_string", 255).nullable()
    val aNumber = integer("a_number").nullable()
    val aOptionalString = varchar("a_optional_string", 255).nullable()
    val parentId = varchar("parent_id", 64).references(Parents.id).uniqueIndex()
    override val primaryKey = PrimaryKey(id)
}

/**
 * The object-valued collection. `name` is NULLABLE on purpose: a NULL tag name is a missing element
 * attribute on the check side (a CEL error, so a deny) and must stay UNKNOWN — never FALSE — in
 * SQL, or a negation readmits the row.
 *
 * `(resource_id, name)` is indexed as a real schema keys a membership lookup. On MySQL a correlated
 * subquery served by that index can drop a binary-collated comparison on `name`, which c1's
 * `Public` turns into an over-grant.
 */
internal object Tags : Table("adversarial_tags") {
    val tagId = varchar("tag_id", 64)
    val name = varchar("name", 255).nullable()
    val resourceId = varchar("resource_id", 64).references(Resources.id)
    val position = integer("position")
    override val primaryKey = PrimaryKey(tagId)

    init {
        index(false, resourceId, name)
    }
}

internal object Categories : Table("adversarial_categories") {
    val id = varchar("id", 64)
    val name = varchar("name", 255)
    val resourceId = varchar("resource_id", 64).references(Resources.id)
    override val primaryKey = PrimaryKey(id)
}

internal object SubCategories : Table("adversarial_sub_categories") {
    val id = varchar("id", 64)
    val name = varchar("name", 255)
    val categoryId = varchar("category_id", 64).references(Categories.id)
    override val primaryKey = PrimaryKey(id)
}

/** The third macro level, for the `macro-depth3-*` actions. A NULL name is a missing attribute. */
internal object Labels : Table("adversarial_labels") {
    val id = varchar("id", 64)
    val name = varchar("name", 255).nullable()
    val subCategoryId = varchar("sub_category_id", 64).references(SubCategories.id)
    override val primaryKey = PrimaryKey(id)
}

/**
 * `aNumberList` as one row per element. A NULL [element] is a null list element, which CEL
 * compares as a value.
 */
internal object NumberListElements : Table("adversarial_number_list") {
    val id = varchar("id", 64)
    val element = double("element").nullable()
    val resourceId = varchar("resource_id", 64).references(Resources.id)
    val position = integer("position")
    override val primaryKey = PrimaryKey(id)
}

/** `aBoolList` as one row per element, as [NumberListElements]. */
internal object BoolListElements : Table("adversarial_bool_list") {
    val id = varchar("id", 64)
    val element = bool("element").nullable()
    val resourceId = varchar("resource_id", 64).references(Resources.id)
    val position = integer("position")
    override val primaryKey = PrimaryKey(id)
}

/** Creation order for `SchemaUtils.create`, and the order the harness seeds and asserts in. */
internal val ADVERSARIAL_TABLES: List<Table> = listOf(
    Resources, Parents, Inners, Tags, NumberListElements, BoolListElements, Categories, SubCategories,
    Labels,
)

// -- the corpus mapped onto those tables ---------------------------------------------------------

/**
 * The corpus's attribute mapping, built with the adapter's own DSL so the harness proves the
 * surface a consumer writes rather than an internal shortcut.
 */
internal val MAPPING: AttributeMappings = corpusMapping(RelationMode.INFERRED)

/**
 * The same mapping with every relation declared by hand through `one(...)`/`many(...)`. The harness
 * replays each case through both and requires the same answer, so neither surface can drift.
 */
internal val DECLARED_MAPPING: AttributeMappings = corpusMapping(RelationMode.DECLARED)

internal enum class RelationMode { INFERRED, DECLARED }

/**
 * A corpus relation in either [mode]: [RelationMode.INFERRED] hands only the table to
 * `relation(...)`, and [RelationMode.DECLARED] states the keys and cardinality the schema implies.
 */
private fun <T : Table> MappingBuilder.link(
    mode: RelationMode,
    table: T,
    from: Column<*>,
    to: Column<*>,
    toOne: Boolean = false,
    element: Column<*>? = null,
    orderBy: Column<*>? = null,
    via: Column<*>? = null,
    block: RelationBuilder<T>.() -> Unit = {},
): AttributeMapping.Relation = when {
    mode == RelationMode.INFERRED && via != null ->
        @Suppress("UNCHECKED_CAST")
        (this as ScopedMappingBuilder).relation(via, block = block as RelationBuilder<Table>.() -> Unit)
    mode == RelationMode.INFERRED ->
        (this as ScopedMappingBuilder).relation(table, element = element, orderBy = orderBy, block = block)
    toOne -> one(table, from = from, to = to, block = block)
    else -> many(table, from = from, to = to, element = element, orderBy = orderBy, block = block)
}

/** DECLARED names no root, exactly as a mapping written before `relation(...)` existed. */
private fun corpusMapping(mode: RelationMode): AttributeMappings = when (mode) {
    RelationMode.INFERRED -> cerbosMapping(root = Resources) { corpusEntries(mode) }
    RelationMode.DECLARED -> cerbosMapping { corpusEntries(mode) }
}

private fun MappingBuilder.corpusEntries(mode: RelationMode) {
    // The primary key, reached as `request.resource.id` rather than through `attr` (the `id-*`
    // actions). An adapter that resolves references by stripping a `request.resource.attr.` prefix
    // never sees this name.
    "request.resource.id" to Resources.id
    "request.resource.attr.aBool" to omitted(Resources.aBool)
    "request.resource.attr.aString" to omitted(Resources.aString)
    "request.resource.attr.aNumber" to omitted(Resources.aNumber)
    "request.resource.attr.aDouble" to omitted(Resources.aDouble)
    "request.resource.attr.aOptionalString" to omitted(Resources.aOptionalString)
    // ISO-date string column; the `p-timestamp` probe asks timestamp() of it, which is why it is
    // deliberately a varchar rather than a temporal column.
    "request.resource.attr.createdBy" to Resources.createdBy
    // Delimited hierarchy path column for the hier-* actions.
    "request.resource.attr.scope" to omitted(Resources.scope)
    // Instant column for the ts-* timestamp() comparison actions.
    "request.resource.attr.createdAt" to omitted(Resources.createdAt)
    // A second instant column, for `temporal-raw-eq`: two instants compared WITHOUT timestamp(),
    // which CEL answers over their strings.
    "request.resource.attr.updatedAt" to omitted(Resources.updatedAt)
    "request.resource.attr.aStatus" to omitted(Resources.aStatus)
    "request.resource.attr.aUuid" to omitted(Resources.aUuid)
    "request.resource.attr.anObjectId" to omitted(Resources.anObjectId)
    "request.resource.attr.aFloat" to omitted(Resources.aFloat)
    "request.resource.attr.aChar" to omitted(Resources.aChar)
    "request.resource.attr.aLetter" to omitted(Resources.aLetter)
    "request.resource.attr.aDate" to omitted(Resources.aDate)
    "request.resource.attr.aDecimal" to omitted(Resources.aDecimal)
    // `owner` and `coOwner` alias columns that `aOptionalString` and `scope` also map, under the
    // OTHER null convention: the oracle sends a real null attribute for them rather than omitting
    // it. Declaring it here is what makes the equality family definite for these two attributes
    // and leaves it untouched for every other mapping
    // (https://github.com/cerbos/query-plan-adapters/issues/308).
    "request.resource.attr.owner" to
        field(Resources.aOptionalString, nulls = NullAttributeRepresentation.EXPLICIT)
    "request.resource.attr.coOwner" to
        field(Resources.scope, nulls = NullAttributeRepresentation.EXPLICIT)
    // A FLAT column wearing a dotted name, the same trick every reference harness uses for the
    // `p-struct` probe. `parent.inner` below is the opposite — a genuine two-level join — and the
    // two are kept side by side so a reader can tell which dotted name emits a subquery.
    "request.resource.attr.obj.inner" to omitted(Resources.aString)
    // The corpus's one REAL to-one chain (the `rel-*` actions). ONE is what tells the adapter the
    // hop can be ABSENT, which the negated shapes discriminate: a row with no parent sends no
    // attribute, so CEL raises a missing-path error and the PDP denies, while an unguarded
    // two-valued read of the hop is TRUE for exactly those rows.
    "request.resource.attr.parent" to link(mode, Parents, Resources.id, Parents.resourceId, toOne = true, via = Parents.resourceId) {
        "aBool" to omitted(Parents.aBool)
        "aString" to omitted(Parents.aString)
        "aNumber" to omitted(Parents.aNumber)
        "aOptionalString" to omitted(Parents.aOptionalString)
        "inner" to link(mode, Inners, Parents.id, Inners.parentId, toOne = true) {
            "aBool" to omitted(Inners.aBool)
            "aString" to omitted(Inners.aString)
            "aNumber" to omitted(Inners.aNumber)
            "aOptionalString" to omitted(Inners.aOptionalString)
        }
    }
    // Two more to-one relations that reach a table twice: `peer` from the resource table to itself,
    // and `stepParent` into the parent table beside `parent`. Each names its key, since a second
    // foreign key between the same tables makes inference ambiguous.
    "request.resource.attr.peer" to link(mode, Resources, Resources.peerId, Resources.id, toOne = true, via = Resources.peerId) {
        "aBool" to omitted(Resources.aBool)
        "aString" to omitted(Resources.aString)
        "aNumber" to omitted(Resources.aNumber)
        "aOptionalString" to omitted(Resources.aOptionalString)
    }
    "request.resource.attr.stepParent" to link(mode, Parents, Resources.id, Parents.stepResourceId, toOne = true, via = Parents.stepResourceId) {
        "aBool" to omitted(Parents.aBool)
        "aString" to omitted(Parents.aString)
        "aNumber" to omitted(Parents.aNumber)
        "aOptionalString" to omitted(Parents.aOptionalString)
    }
    // Scalar lists, one related row per element; a NULL element column is a null element.
    "request.resource.attr.aNumberList" to
        link(mode, NumberListElements, Resources.id, NumberListElements.resourceId, element = NumberListElements.element, orderBy = NumberListElements.position)
    "request.resource.attr.aBoolList" to
        link(mode, BoolListElements, Resources.id, BoolListElements.resourceId, element = BoolListElements.element, orderBy = BoolListElements.position)
    "request.resource.attr.tags" to link(mode, Tags, Resources.id, Tags.resourceId, orderBy = Tags.position) {
        "id" to Tags.tagId
        "name" to Tags.name
    }
    // The scalar projection of the same relation, for `null in R.attr.tagNames`: each element IS a
    // value, and a NULL name column is an explicit null list element on the check side.
    "request.resource.attr.tagNames" to
        link(mode, Tags, Resources.id, Tags.resourceId, element = Tags.name, orderBy = Tags.position)
    "request.resource.attr.categories" to
        link(mode, Categories, Resources.id, Categories.resourceId) {
            "name" to Categories.name
            "subCategories" to
                link(mode, SubCategories, Categories.id, SubCategories.categoryId) {
                    "name" to SubCategories.name
                    // Third macro level, for the macro-depth3-* actions.
                    "labels" to link(mode, Labels, SubCategories.id, Labels.subCategoryId) {
                        "name" to Labels.name
                    }
                }
        }
    // Multi-hop chain probe (W1): mainCategory is a SINGLE nested object on the check side (every
    // seed holds at most one category), so CEL evaluates dotted chains like
    // R.attr.mainCategory.subCategories naturally — while the ADAPTER maps the same path through
    // TWO collection hops, pinning that chained variables join through every intermediate hop,
    // never off the root.
    "request.resource.attr.mainCategory" to
        link(mode, Categories, Resources.id, Categories.resourceId) {
            "name" to Categories.name
            "subCategories" to
                link(mode, SubCategories, Categories.id, SubCategories.categoryId) {
                    "name" to SubCategories.name
                }
            // subNames: the same 2-hop chain but with an element column, so plain `in` membership
            // compares the flattened tail's name.
            "subNames" to link(mode, SubCategories, Categories.id, SubCategories.categoryId, element = SubCategories.name)
        }
}

/**
 * A column `resources.json` omits when it is NULL: the attribute is missing, not null, so a null
 * literal compared against it is refused (docs/adr/0004).
 */
private fun omitted(column: Column<*>): AttributeMapping.Field =
    AttributeMapping.field(column, NullAttributeRepresentation.OMITTED)

/**
 * The same mapping with every per-attribute null convention stripped, so the call-level option is
 * the only thing governing null operands.
 *
 * The #302 completeness guard is a statement about that option: every corpus action carrying a null
 * literal must be rejected under OMITTED. Declaring `owner`/`coOwner` as explicit-null (#308)
 * deliberately overrides the option for those two attributes — which would otherwise read as the
 * guard going quiet, when in fact it is the per-attribute declaration doing exactly its job.
 * Stripping the declarations keeps the guard testing what it was written to test.
 */
internal val MAPPING_WITHOUT_NULL_CONVENTIONS: AttributeMappings = AttributeMappings.of(
    MAPPING.entries.mapValues { (_, mapping) ->
        when (mapping) {
            is AttributeMapping.Field -> AttributeMapping.field(mapping.column)
            is AttributeMapping.Relation -> mapping
        }
    },
)
