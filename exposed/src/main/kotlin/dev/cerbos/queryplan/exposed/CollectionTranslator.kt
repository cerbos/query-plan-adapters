package dev.cerbos.queryplan.exposed

import com.google.protobuf.Value
import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter
import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter.Expression.Operand
import dev.cerbos.queryplan.exposed.sql.NeverNull
import dev.cerbos.queryplan.exposed.sql.NullIfPoisoned
import dev.cerbos.queryplan.exposed.sql.ScoreCase
import dev.cerbos.queryplan.exposed.sql.nullIfUndetermined
import org.jetbrains.exposed.v1.core.Alias
import org.jetbrains.exposed.v1.core.Coalesce
import org.jetbrains.exposed.v1.core.CustomOperator
import org.jetbrains.exposed.v1.core.EqOp
import org.jetbrains.exposed.v1.core.Expression
import org.jetbrains.exposed.v1.core.IntegerColumnType
import org.jetbrains.exposed.v1.core.LongColumnType
import org.jetbrains.exposed.v1.core.Max
import org.jetbrains.exposed.v1.core.NotOp
import org.jetbrains.exposed.v1.core.Op
import org.jetbrains.exposed.v1.core.PlusOp
import org.jetbrains.exposed.v1.core.Sum
import org.jetbrains.exposed.v1.core.Table
import org.jetbrains.exposed.v1.core.intLiteral

/**
 * `exists`, `all` and `exists_one`, each lowered to one scoring subquery rather than `EXISTS`, which
 * collapses an UNKNOWN body to FALSE. `exists` and `all` absorb errors as CEL does; `exists_one` is
 * strict. ERROR becomes SQL UNKNOWN.
 */
internal class CollectionTranslator(private val translation: Translation) {

    fun translate(operator: String, operands: List<Operand>, scope: Scope): Op<Boolean> {
        if (operands.size != 2) {
            throw Refusals.malformed("$operator requires exactly 2 operands, got ${operands.size}")
        }
        val collectionOperand = operands[0]
        val lambdaOperand = operands[1]
        // A two-variable lambda is refused for what it binds, before the range is resolved: over a
        // map the range is an attribute no mapping can declare, and an unmapped-attribute error
        // would send the caller to fix a mapping that cannot help.
        if (lambdaOperand.nodeCase == Operand.NodeCase.EXPRESSION && lambdaOperand.expression.operator == "lambda" &&
            lambdaOperand.expression.operandsCount == 3
        ) {
            ParsedLambda.parse(lambdaOperand, "", "", "")
        }

        // The planner ships a literal list past its 10-element unroll threshold; fold it the same way. It
        // counts as a macro level, because the fold duplicates the body per element.
        if (collectionOperand.nodeCase == Operand.NodeCase.VALUE) {
            return translation.walker.enterMacro(operator) {
                foldKnownValues(operator, collectionOperand.value, lambdaOperand, scope)
            }
        }
        // A list the planner assembles with list(...) from constants alone (principal structs,
        // say) folds exactly like one it ships as a value.
        PlanValues.literalListElements(collectionOperand)?.let { elements ->
            val asValue = Value.newBuilder()
                .setListValue(com.google.protobuf.ListValue.newBuilder().addAllValues(elements))
                .build()
            return translation.walker.enterMacro(operator) {
                foldKnownValues(operator, asValue, lambdaOperand, scope)
            }
        }
        if (PlanWalker.isComputedList(collectionOperand)) {
            return translation.walker.enterMacro(operator) {
                overComputedList(operator, collectionOperand, lambdaOperand, scope)
            }
        }
        if (collectionOperand.nodeCase != Operand.NodeCase.VARIABLE) {
            throw RelationRefusals.computedCollection(operator)
        }
        val collection = scope.collection(collectionOperand.variable)
        val lambda = ParsedLambda.parse(
            lambdaOperand,
            "$operator second operand must be a lambda",
            "$operator supports single-variable lambdas only",
            "$operator lambda variable must be a variable operand",
        )

        return translation.walker.enterMacro(operator) {
            when (operator) {
                // The dominant score with the empty collection folded to 0 and "only undetermined
                // elements" (max score 1) mapped to SQL NULL. A two-valued equality against the
                // witness score then yields TRUE / FALSE / UNKNOWN exactly per the CEL table.
                "exists" -> scored(collection, lambda, scope, trueScore = 2, falseScore = 0, witness = 2)
                "all" -> scored(collection, lambda, scope, trueScore = 0, falseScore = 2, witness = 0)
                "exists_one" -> strictlyOne(collection, lambda, scope)
                else -> throw Refusals.internal("Unsupported collection operator: $operator")
            }
        }
    }

    /**
     * `NULLIF(COALESCE(MAX(CASE WHEN body THEN t WHEN NOT body THEN f ELSE 1 END), 0), 1) = witness`:
     * 2 decides, 0 is the opposite, 1 is undetermined and becomes UNKNOWN through NULLIF.
     */
    private fun scored(
        collection: Resolution.Collection,
        lambda: ParsedLambda,
        scope: Scope,
        trueScore: Int,
        falseScore: Int,
        witness: Int,
    ): Op<Boolean> {
        val subqueries = translation.subqueries
        val chain = subqueries.chain(collection.owner, collection.hops)
        val body = translateBody(collection, lambda, scope, chain.tail)
        // A body that is never NULL has no undetermined element: a plain EXISTS, which an index serves.
        if (collection.leadingHops.isEmpty() && NeverNull.of(body)) {
            return if (trueScore > falseScore) {
                subqueries.existsOver(chain, body)
            } else {
                NotOp(subqueries.existsOver(chain, NotOp(body)))
            }
        }
        val score = nullIfUndetermined(
            Coalesce<Int, Int?>(
                Max<Int, Int>(ScoreCase(body, trueScore, falseScore, intLiteral(1), chain.tail), IntegerColumnType()),
                intLiteral(0),
            ),
        )
        return EqOp(subqueries.aggregateOver(collection, chain, IntegerColumnType(), score), intLiteral(witness))
    }

    /** `exists_one`: exactly one element satisfies the body, and none is undetermined. */
    private fun strictlyOne(
        collection: Resolution.Collection,
        lambda: ParsedLambda,
        scope: Scope,
    ): Op<Boolean> =
        EqOp(strictCount(collection) { alias -> translateBody(collection, lambda, scope, alias) }, intLiteral(1))

    /**
     * How many elements [body] holds for, SQL NULL when it is undetermined for any: `exists_one` and
     * `filter` absorb no error.
     *
     * `NULLIF(GREATEST(COALESCE(SUM(score), 0), -1), -1)` over one score per element: 1 for a match,
     * 0 for none, and minus the collection's row count for an undetermined one. No number of matches
     * outweighs one undetermined element, so the sum is negative exactly when there is one. One
     * aggregate holds the body once, and the count is read only for an undetermined element.
     */
    fun strictCount(collection: Resolution.Collection, body: (Alias<Table>) -> Op<Boolean>): Expression<Int?> {
        val subqueries = translation.subqueries
        val chain = subqueries.chain(collection.owner, collection.hops)
        val outweighsEveryMatch = CustomOperator(
            "-",
            LongColumnType(),
            intLiteral(0),
            subqueries.rowCount(collection.owner, collection.hops),
        )
        val total = Coalesce<Int, Int?>(
            Sum<Int>(ScoreCase(body(chain.tail), 1, 0, outweighsEveryMatch, chain.tail), IntegerColumnType()),
            intLiteral(0),
        )
        return subqueries.aggregateOver(collection, chain, IntegerColumnType(), NullIfPoisoned(total))
    }

    /** The lambda body against the subquery's element; outer references correlate through delegation. */
    private fun translateBody(
        collection: Resolution.Collection,
        lambda: ParsedLambda,
        scope: Scope,
        alias: Alias<Table>,
    ): Op<Boolean> = translation.walker.traverse(
        lambda.body,
        LambdaScope(translation, alias, collection.tail, lambda.variable, scope),
    )

    /** Folds a macro over a literal value list into the `or`/`and` the planner would have unrolled. */
    private fun foldKnownValues(
        operator: String,
        collection: Value,
        lambdaOperand: Operand,
        scope: Scope,
    ): Op<Boolean> {
        if (operator != "exists" && operator != "all" && operator != "exists_one") {
            throw RelationRefusals.unfoldableValueCollection(operator)
        }
        if (collection.kindCase != Value.KindCase.LIST_VALUE) {
            // CEL refuses a scalar as a comprehension range, so the planner never folds one.
            throw Refusals.malformed("$operator over a literal collection requires a list value")
        }
        val lambda = ParsedLambda.parse(
            lambdaOperand,
            "$operator second operand must be a lambda",
            "$operator over a literal collection supports single-variable lambdas only",
            "$operator lambda variable must be a variable operand",
        )
        val elements = collection.listValue.valuesList
        // CEL identity over the empty collection: exists() and exists_one() match nothing, all()
        // matches everything. All DEFINITE, so a constant is the whole answer.
        if (elements.isEmpty()) {
            return if (operator == "all") Op.TRUE else Op.FALSE
        }
        if (operator == "exists_one") {
            return exactlyOneOf(elements.map { element ->
                translation.walker.traverse(substitute(lambda.body, lambda.variable, element), scope)
            })
        }
        val combined = PlanResourcesFilter.Expression.newBuilder()
            .setOperator(if (operator == "exists") "or" else "and")
        elements.forEach { element ->
            combined.addOperands(substitute(lambda.body, lambda.variable, element))
        }
        return translation.walker.traverse(Operand.newBuilder().setExpression(combined).build(), scope)
    }

    /**
     * `exists` or `all` over a list built from expressions, folded by [PlanWalker.overComputedList]. A
     * body reading a member of the element is refused.
     */
    private fun overComputedList(
        operator: String,
        collection: Operand,
        lambdaOperand: Operand,
        scope: Scope,
    ): Op<Boolean> {
        if (operator != "exists" && operator != "all") {
            throw Refusals.unsupported(
                "$operator over a list built from expressions is not supported: only exists() and " +
                    "all() fold into a flat filter",
            )
        }
        val lambda = ParsedLambda.parse(
            lambdaOperand,
            "$operator second operand must be a lambda",
            "$operator supports single-variable lambdas only",
            "$operator lambda variable must be a variable operand",
        )
        val elements = collection.expression.operandsList
        val bodies = elements.map { substituteOperand(lambda.body, lambda.variable, it) }
        return translation.walker.overComputedList(elements, bodies, operator == "exists", scope)
    }

    /**
     * Replaces [variable] with [replacement] in a body, respecting shadowing as [substitute] does.
     * A member read of the variable (`variable.f`) is refused: the replacement is an expression,
     * not a row with members.
     */
    private fun substituteOperand(operand: Operand, variable: String, replacement: Operand): Operand =
        when (operand.nodeCase) {
            Operand.NodeCase.VARIABLE -> when {
                operand.variable == variable -> replacement
                operand.variable.startsWith("$variable.") -> throw Refusals.unsupported(
                    "Cannot resolve \"${operand.variable}\": a member of a list element built from an " +
                        "expression has no column",
                )
                else -> operand
            }
            Operand.NodeCase.EXPRESSION -> {
                val expression = operand.expression
                val rebuilt = expression.toBuilder()
                val operands = expression.operandsList
                if (expression.operator in LAMBDA_BINDING_OPERATORS && operands.size == 2 &&
                    shadows(operands[1], variable)
                ) {
                    rebuilt.setOperands(0, substituteOperand(operands[0], variable, replacement))
                } else {
                    operands.forEachIndexed { index, nested ->
                        rebuilt.setOperands(index, substituteOperand(nested, variable, replacement))
                    }
                }
                Operand.newBuilder().setExpression(rebuilt).build()
            }
            else -> operand
        }

    /**
     * `exists_one` over a literal list: `score_1 + score_2 + ... = 1`, each score 1 for a body that
     * holds, 0 for one that does not and NULL for an undetermined one, which makes the sum NULL.
     */
    private fun exactlyOneOf(bodies: List<Op<Boolean>>): Op<Boolean> {
        if (bodies.size > EXISTS_ONE_FOLD_LIMIT) {
            throw Refusals.unsupported(
                "exists_one over a literal list of ${bodies.size} elements is not supported: it " +
                    "lowers to a pairwise exclusion, quadratic in the list, and is refused past " +
                    "$EXISTS_ONE_FOLD_LIMIT elements",
            )
        }
        val matches = bodies.map<Op<Boolean>, Expression<Int>> { ScoreCase(it, 1, 0, whenUndetermined = null) }
            .reduce { sum, score -> PlusOp<Int, Int>(sum, score, IntegerColumnType()) }
        return EqOp(matches, intLiteral(1))
    }

    /** Substitutes a lambda's iteration variable with one element, stopping at a nested macro that rebinds it. */
    fun substitute(operand: Operand, variable: String, element: Value): Operand =
        when (operand.nodeCase) {
            Operand.NodeCase.VARIABLE -> {
                val name = operand.variable
                when {
                    name == variable -> Operand.newBuilder().setValue(element).build()
                    name.startsWith("$variable.") ->
                        Operand.newBuilder()
                            .setValue(drill(name, name.substring(variable.length + 1), element))
                            .build()
                    else -> operand
                }
            }
            Operand.NodeCase.EXPRESSION -> {
                val expression = operand.expression
                val rebuilt = expression.toBuilder()
                val operands = expression.operandsList
                if (expression.operator in LAMBDA_BINDING_OPERATORS &&
                    operands.size == 2 &&
                    shadows(operands[1], variable)
                ) {
                    rebuilt.setOperands(0, substitute(operands[0], variable, element))
                } else {
                    operands.forEachIndexed { index, nested ->
                        rebuilt.setOperands(index, substitute(nested, variable, element))
                    }
                }
                Operand.newBuilder().setExpression(rebuilt).build()
            }
            else -> operand
        }

    private fun shadows(lambdaOperand: Operand, variable: String): Boolean {
        if (lambdaOperand.nodeCase != Operand.NodeCase.EXPRESSION ||
            lambdaOperand.expression.operator != "lambda"
        ) {
            return false
        }
        val operands = lambdaOperand.expression.operandsList
        return operands.size == 2 &&
            operands[1].nodeCase == Operand.NodeCase.VARIABLE &&
            operands[1].variable == variable
    }

    private fun drill(reference: String, path: String, element: Value): Value {
        var current = element
        path.split('.').forEach { segment ->
            if (current.kindCase != Value.KindCase.STRUCT_VALUE ||
                !current.structValue.containsFields(segment)
            ) {
                throw RelationRefusals.unresolvableFoldedElement(reference, segment)
            }
            current = current.structValue.getFieldsOrThrow(segment)
        }
        return current
    }

    private companion object {
        /** Operators whose second operand is a lambda that binds an iteration variable. */
        val LAMBDA_BINDING_OPERATORS = setOf("exists", "exists_one", "all", "filter", "map", "except")

        /** The longest literal list `exists_one` is folded over; see [exactlyOneOf]. */
        const val EXISTS_ONE_FOLD_LIMIT = 32
    }
}
