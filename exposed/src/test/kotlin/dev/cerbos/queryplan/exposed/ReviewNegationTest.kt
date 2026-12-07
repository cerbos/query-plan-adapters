package dev.cerbos.queryplan.exposed

import com.google.protobuf.ListValue
import com.google.protobuf.NullValue
import com.google.protobuf.Value
import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter
import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter.Expression.Operand
import org.jetbrains.exposed.v1.core.Op
import org.jetbrains.exposed.v1.core.Table
import org.jetbrains.exposed.v1.jdbc.Database
import org.jetbrains.exposed.v1.jdbc.SchemaUtils
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

/**
 * Hand-built plan operands, shared by the review suites.
 *
 * Hand-built because the shape has no fixture to read, which is true for two different reasons and
 * the KIND depends on which:
 *
 *  - a shape a policy CAN reach that the corpus does not carry yet is a KIND 3 corpus gap, pinned
 *    here as a bridge and deleted when its case lands;
 *  - a shape about the CALLER's query — [ReviewCompositionTest] — is KIND 2, which no corpus action can state at all, and is permanent.
 *
 * Each class says which it is, and each caller states the CEL a real policy would write to reach
 * its shape. Where a fixture does exist, the review reads it (docs/adr/0006).
 */
internal object ReviewPlans {

    fun variable(name: String): Operand = Operand.newBuilder().setVariable(name).build()

    fun value(constant: Any?): Operand = Operand.newBuilder().setValue(protobuf(constant)).build()

    fun expression(operator: String, vararg operands: Operand): Operand = Operand.newBuilder()
        .setExpression(
            PlanResourcesFilter.Expression.newBuilder()
                .setOperator(operator)
                .addAllOperands(operands.toList()),
        )
        .build()

    /** A conditional plan over [condition], as `ExposedQueryPlanAdapter.toFilter` takes it. */
    fun conditional(condition: Operand): PlanResourcesFilter = PlanResourcesFilter.newBuilder()
        .setKind(PlanResourcesFilter.Kind.KIND_CONDITIONAL)
        .setCondition(condition)
        .build()

    private fun protobuf(constant: Any?): Value = when (constant) {
        null -> Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build()
        is String -> Value.newBuilder().setStringValue(constant).build()
        is Boolean -> Value.newBuilder().setBoolValue(constant).build()
        is Number -> Value.newBuilder().setNumberValue(constant.toDouble()).build()
        is List<*> -> Value.newBuilder()
            .setListValue(ListValue.newBuilder().addAllValues(constant.map(::protobuf)))
            .build()
        else -> throw IllegalArgumentException("No protobuf Value for ${constant::class}")
    }
}

/**
 * Review of the two-valued constants an unsolvable concatenation folds to.
 *
 * `TriLogic` exists because `NOT FALSE` is TRUE and `NOT TRUE` is FALSE while `NOT UNKNOWN` stays
 * UNKNOWN, so every fold to a CONSTANT is a claim that no row can make the expression a CEL
 * evaluation error. The corpus carries `!((x + "!") == "nope")` and `(x + "!") != "nope"`; these
 * are the other two polarities of the same fold.
 *
 * KIND 3 — a policy can reach these, and the corpus does not carry them yet. Each case names the
 * CEL that reaches it; the plans are hand-built because there is no fixture to read. Delete each
 * when its case lands.
 */
class ReviewNegationTest {

    @Test
    fun `a negated unsolvable inequality must not select the NULL rows`() {
        // Corpus gap. CEL: `!((R.attr.aOptionalString + "!") != "nope")`. The `ne` arm of the same fold
        // returned `IsNotNullOp`, so the negation rendered `NOT (A_OPTIONAL_STRING IS NOT NULL)` —
        // a predicate that selects the NULL rows and nothing else, which is the exact complement
        // of what `check()` allows.
        val unsolvable = ReviewPlans.expression(
            "ne",
            ReviewPlans.expression(
                "add",
                ReviewPlans.variable("request.resource.attr.aOptionalString"),
                ReviewPlans.value("!"),
            ),
            ReviewPlans.value("nope"),
        )
        assertEquals(emptyList<String>(), idsOf(translate(ReviewPlans.expression("not", unsolvable))))
    }

    @Test
    fun `an unsolvable string concatenation is false for every row`() {
        // Corpus gap. CEL: `(R.attr.aOptionalString + "!") == "nope"`. Unnegated, the fold is FALSE
        // for every row, NULL or not.
        val unsolvable = ReviewPlans.expression(
            "eq",
            ReviewPlans.expression(
                "add",
                ReviewPlans.variable("request.resource.attr.aOptionalString"),
                ReviewPlans.value("!"),
            ),
            ReviewPlans.value("nope"),
        )
        assertEquals(emptyList<String>(), idsOf(translate(unsolvable)))
    }

    companion object {
        object NegDocs : Table("review_neg_docs") {
            val id = varchar("id", 32)

            /** Undeclared, so a NULL here is a MISSING attribute on the check side (ADR 0004). */
            val aOptionalString = varchar("a_optional_string", 64).nullable()
            override val primaryKey = PrimaryKey(id)
        }

        val MAPPING: AttributeMappings = cerbosMapping {
            "request.resource.attr.aOptionalString" to NegDocs.aOptionalString
        }

        private val database by lazy {
            val db = Database.connect("jdbc:h2:mem:review_neg;DB_CLOSE_DELAY=-1", driver = "org.h2.Driver")
            transaction(db) { seed() }
            db
        }

        fun translate(condition: Operand): Op<Boolean> =
            ExposedQueryPlanAdapter.toFilter(ReviewPlans.conditional(condition), Options.of(MAPPING)).toOp()

        fun idsOf(op: Op<Boolean>): List<String> = transaction(database) {
            NegDocs.selectAll().where(op).map { it[NegDocs.id] }.sorted()
        }

        /**
         * | id | aOptionalString |
         * |----|-----------------|
         * | d1 | NULL            |
         * | d2 | "a"             |
         * | d3 | "b"             |
         * | d4 | NULL            |
         *
         * Two NULL rows and two present ones: a fold to a constant returns all four, and every
         * expectation below is the empty set.
         */
        private fun seed() {
            SchemaUtils.create(NegDocs)
            listOf("d1" to null, "d2" to "a", "d3" to "b", "d4" to null).forEach { (docId, optional) ->
                NegDocs.insert {
                    it[id] = docId
                    it[aOptionalString] = optional
                }
            }
        }
    }
}
