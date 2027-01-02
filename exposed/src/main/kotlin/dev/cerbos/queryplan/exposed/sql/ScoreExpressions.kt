package dev.cerbos.queryplan.exposed.sql

import org.jetbrains.exposed.v1.core.Alias
import org.jetbrains.exposed.v1.core.ComplexExpression
import org.jetbrains.exposed.v1.core.CustomFunction
import org.jetbrains.exposed.v1.core.Expression
import org.jetbrains.exposed.v1.core.ExpressionWithColumnType
import org.jetbrains.exposed.v1.core.IColumnType
import org.jetbrains.exposed.v1.core.IntegerColumnType
import org.jetbrains.exposed.v1.core.Op
import org.jetbrains.exposed.v1.core.QueryBuilder
import org.jetbrains.exposed.v1.core.Table
import org.jetbrains.exposed.v1.core.append
import org.jetbrains.exposed.v1.core.intLiteral
import org.jetbrains.exposed.v1.core.vendors.SQLiteDialect
import org.jetbrains.exposed.v1.core.vendors.currentDialect

/** `NULLIF(fold, 1)`: only undetermined elements scored (1, the lowest score), which CEL calls an error. */
internal fun nullIfUndetermined(fold: Expression<Int>): ExpressionWithColumnType<Int> =
    CustomFunction("NULLIF", IntegerColumnType(), fold, intLiteral(1))

/**
 * Scores one element: `CASE (body) WHEN TRUE THEN <whenTrue> WHEN FALSE THEN <whenFalse> ELSE
 * <whenUndetermined> END`, or no `ELSE`, so SQL NULL, when [whenUndetermined] is `null`. An UNKNOWN
 * body takes the `ELSE` rather than collapsing to FALSE.
 *
 * The simple `CASE` holds [body] once. The searched form, `WHEN (body) ... WHEN NOT (body)`, held it
 * twice, so a macro nested in a macro doubled the statement at every level.
 *
 * Inside an aggregate, [element] is the subquery's own row, and the operand reads it through a
 * disjunct that is never TRUE: an aggregate over only outer columns belongs to the outer query,
 * which PostgreSQL, SQLite and MySQL reject. `body OR FALSE` is `body` in three-valued logic.
 */
internal class ScoreCase(
    private val body: Expression<Boolean>,
    private val whenTrue: Int,
    private val whenFalse: Int,
    private val whenUndetermined: Expression<*>?,
    private val element: Alias<Table>? = null,
) : ExpressionWithColumnType<Int>(), ComplexExpression {
    override val columnType: IColumnType<Int> = IntegerColumnType()

    override fun toQueryBuilder(queryBuilder: QueryBuilder) {
        val anchor = element?.let { it[it.delegate.columns.first()] }
        queryBuilder {
            append("CASE (")
            if (anchor == null) {
                append(body)
            } else {
                append("(", body, ") OR (", anchor, " IS NULL AND ", anchor, " IS NOT NULL)")
            }
            append(") WHEN ", Op.TRUE, " THEN ", whenTrue.toString())
            append(" WHEN ", Op.FALSE, " THEN ", whenFalse.toString())
            if (whenUndetermined != null) append(" ELSE ", whenUndetermined)
            append(" END")
        }
    }
}

/**
 * `NULLIF(GREATEST(total, -1), -1)`: a strict count poisoned by an undetermined element is negative,
 * whatever it adds up to, and becomes NULL. SQLite spells the two-argument maximum `MAX`.
 */
internal class NullIfPoisoned(private val total: Expression<*>) : ExpressionWithColumnType<Int>() {
    override val columnType: IColumnType<Int> = IntegerColumnType()

    override fun toQueryBuilder(queryBuilder: QueryBuilder): Unit = queryBuilder {
        append("NULLIF(", if (currentDialect is SQLiteDialect) "MAX(" else "GREATEST(", total, ", -1), -1)")
    }
}

/** [value], or SQL NULL when [guard] fails: `CASE WHEN guard THEN value END`, with no `ELSE` on purpose. */
internal class ScoreGuard<T>(
    private val guard: Expression<Boolean>,
    private val value: Expression<T>,
    override val columnType: IColumnType<T & Any>,
) : ExpressionWithColumnType<T>(), ComplexExpression {
    override fun toQueryBuilder(queryBuilder: QueryBuilder) {
        queryBuilder {
            append("CASE WHEN ")
            append(guard)
            append(" THEN ")
            append(value)
            append(" END")
        }
    }
}
