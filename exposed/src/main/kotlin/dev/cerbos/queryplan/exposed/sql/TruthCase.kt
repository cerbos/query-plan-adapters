package dev.cerbos.queryplan.exposed.sql

import org.jetbrains.exposed.v1.core.ComplexExpression
import org.jetbrains.exposed.v1.core.Expression
import org.jetbrains.exposed.v1.core.Op
import org.jetbrains.exposed.v1.core.QueryBuilder
import org.jetbrains.exposed.v1.core.append

/**
 * `CASE (condition) WHEN TRUE THEN whenTrue WHEN FALSE THEN whenFalse END`: the CEL ternary as a
 * predicate, UNKNOWN where [condition] is. It holds [condition] once, where a ternary spelled with
 * AND, OR and NOT holds it four times and quadruples under every ternary nested in a condition.
 */
internal class TruthCase(
    val condition: Expression<Boolean>,
    val whenTrue: Expression<Boolean>,
    val whenFalse: Expression<Boolean>,
) : Op<Boolean>(), ComplexExpression {
    override fun toQueryBuilder(queryBuilder: QueryBuilder): Unit = queryBuilder {
        append("CASE (", condition, ") WHEN ", Op.TRUE, " THEN (", whenTrue, ")")
        append(" WHEN ", Op.FALSE, " THEN (", whenFalse, ") END")
    }
}
