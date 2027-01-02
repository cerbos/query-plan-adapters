/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.jpa;

import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter;
import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter.Expression.Operand;

import jakarta.persistence.criteria.CriteriaBuilder;
import jakarta.persistence.criteria.Expression;
import jakarta.persistence.criteria.Predicate;
import jakarta.persistence.criteria.Subquery;

import com.google.protobuf.Value;

import java.util.List;

/**
 * Translates {@code exists}, {@code exists_one} and {@code all} over a relation chain, and
 * folds them over a literal list. The subqueries come from {@link ChainSubqueries}. {@code filter} in boolean position is refused by the walk, and
 * {@code size(filter(...))} belongs to {@link SizeTranslator}.
 */
final class CollectionTranslator {

    private final CriteriaBuilder cb;
    private final PlanWalker walker;
    private final ChainSubqueries subqueries;
    private final ObjectAttributeTranslator objects;
    private final LeafTranslator leaf;
    private final TriPredicate tri;

    CollectionTranslator(CriteriaBuilder cb, PlanWalker walker, ChainSubqueries subqueries,
                         ObjectAttributeTranslator objects, LeafTranslator leaf,
                         TriPredicate tri) {
        this.cb = cb;
        this.leaf = leaf;
        this.tri = tri;
        this.walker = walker;
        this.subqueries = subqueries;
        this.objects = objects;
    }

    /**
     * Translates a macro over a relation as a tri-state predicate scoring each element, because a plain
     * EXISTS turns an erroring body into FALSE. Each level adds one subquery; the depth is
     * bounded by {@link JpaQueryPlanAdapter.Options#withMaxMacroDepth}.
     */
    Predicate handleCollectionOperator(String op, List<Operand> operands, Scope scope) {
        if (operands.size() != 2) {
            throw Refusals.malformed(op + " requires exactly 2 operands");
        }
        Operand listOperand = operands.get(0);
        Operand lambdaOperand = operands.get(1);

        if (listOperand.getNodeCase() == Operand.NodeCase.VARIABLE
                && ObjectAttributeTranslator.isObject(scope, listOperand.getVariable())) {
            return objects.macro(op, listOperand.getVariable(), lambdaOperand, scope);
        }

        if (isTwoVariableLambda(lambdaOperand)) {
            return handleTwoVariableMacro(op, listOperand, lambdaOperand, scope);
        }

        // The planner unrolls a macro over a known list of up to 10 elements itself; above
        // that the list arrives as the collection operand, so fold it here the same way.
        if (listOperand.getNodeCase() == Operand.NodeCase.VALUE) {
            return walker.enterMacro(op,
                    () -> handleKnownValueCollection(op, listOperand.getValue(), lambdaOperand, scope));
        }

        if (PlanWalker.isComputedList(listOperand)) {
            return walker.enterMacro(op,
                    () -> handleComputedList(op, listOperand, lambdaOperand, scope));
        }

        if (listOperand.getNodeCase() != Operand.NodeCase.VARIABLE) {
            // e.g. `tags.map(...).exists(...)`: legal CEL with no join chain.
            throw Refusals.unsupported(op + " first operand must be a variable");
        }
        if (lambdaOperand.getNodeCase() != Operand.NodeCase.EXPRESSION
                || !"lambda".equals(lambdaOperand.getExpression().getOperator())) {
            throw Refusals.malformed(op + " second operand must be a lambda");
        }

        String collectionVar = listOperand.getVariable();
        if (!(scope.resolve(collectionVar) instanceof Scope.ResolvedRelation ref)) {
            throw Refusals.unmapped(
                    op + " requires a Relation mapping for " + collectionVar);
        }

        ParsedLambda lambda = ParsedLambda.parse(lambdaOperand,
                op + " second operand must be a lambda",
                "lambda requires exactly 2 operands",
                "lambda variable must be a variable operand");
        Operand body = lambda.body();
        String lambdaVarName = lambda.varName();

        // Each call builds a fresh Predicate tree: Hibernate 6 negation is stateful.
        SubqueryBodyBuilder bodyBuilder = (sub, tailJoin, rebased) -> walker.traverse(body,
                Scope.lambda(tailJoin, sub, ref.tail(), lambdaVarName, rebased));

        if (!ref.isChained() && NeverNullBody.holds(body, lambdaVarName, null, leaf)) {
            Predicate plain = walker.enterMacro(op,
                    () -> plainMacro(op, scope, ref, body, lambdaVarName));
            if (plain != null) {
                return plain;
            }
        }

        return walker.enterMacro(op, () -> switch (op) {
            case "exists" -> macroScore(scope, ref,
                    subqueries.macroScoreSubquery(scope, ref, bodyBuilder, 2, 0), 2);
            case "all" -> macroScore(scope, ref,
                    subqueries.macroScoreSubquery(scope, ref, bodyBuilder, 0, 2), 0);
            case "exists_one" -> tri.compare("eq", subqueries.requireLeadingHops(scope, ref,
                    subqueries.strictMatchCountSubquery(scope, ref, bodyBuilder), Long.class), 1L);
            default -> throw Refusals.internal("Unsupported collection operator: " + op);
        });
    }

    /**
     * {@code score = holds}, where the subquery's score is {@code holds} when the macro is
     * TRUE, {@code 2 - holds} when it is FALSE and NULL when it is UNKNOWN.
     */
    private Predicate macroScore(Scope scope, Scope.ResolvedRelation ref, Subquery<Integer> sub,
                                 int holds) {
        Expression<Integer> score = subqueries.requireLeadingHops(scope, ref, sub, Integer.class);
        Expression<Integer> determined = cb.coalesce(score, TriPredicate.UNKNOWN);
        return tri.scored(cb.equal(score, holds), () -> holds == TriPredicate.TRUE
                ? determined : cb.diff(TriPredicate.TRUE, determined));
    }

    /**
     * A macro whose body {@link NeverNullBody} proves never UNKNOWN needs no element score:
     * {@code EXISTS}, {@code NOT EXISTS} of the negated body, or a count. Null when unproven.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private Predicate plainMacro(String op, Scope scope, Scope.ResolvedRelation ref,
                                 Operand body, String lambdaVarName) {
        boolean counted = "exists_one".equals(op);
        ChainSubquery<?> cs = counted ? subqueries.countSubquery(scope, ref)
                : subqueries.chainSubquery(Integer.class, scope, ref);
        Scope element = Scope.lambda(cs.tailJoin(), cs.sub(), ref.tail(), lambdaVarName,
                cs.rebasedOuter());
        if (!NeverNullBody.holds(body, lambdaVarName, element, leaf)) {
            return null;
        }
        Predicate matches = walker.traverse(body, element);
        subqueries.restrict(cs, "all".equals(op) ? tri.not(matches) : matches);
        if (counted) {
            return tri.neverUnknown(cb.equal(cs.sub(), 1L));
        }
        cs.sub().select((Expression) cb.literal(1));
        return tri.neverUnknown(
                "all".equals(op) ? cb.not(cb.exists(cs.sub())) : cb.exists(cs.sub()));
    }

    /** Folds a macro over a literal list into {@code or}/{@code and}; {@code exists_one} is the strict count equal to 1. */
    private Predicate handleKnownValueCollection(String op, Value collectionValue,
                                                 Operand lambdaOperand, Scope scope) {
        if (!"exists".equals(op) && !"all".equals(op) && !"exists_one".equals(op)) {
            throw Refusals.unsupported(op
                    + " over a literal collection value is not supported. "
                    + "Only exists(), all() and exists_one() can be folded into a flat filter.");
        }
        if (collectionValue.getKindCase() != Value.KindCase.LIST_VALUE) {
            // CEL cannot iterate a scalar, so the planner cannot emit this.
            throw Refusals.malformed(op
                    + " over a literal collection requires a list value");
        }
        ParsedLambda lambda = ParsedLambda.parse(lambdaOperand,
                op + " second operand must be a lambda",
                op + " over a literal collection supports single-variable lambdas only",
                "lambda variable must be a variable operand");

        if ("exists_one".equals(op)) {
            return tri.compare("eq",
                    literalStrictCount(cb, tri, walker, collectionValue, lambda, scope), 1L);
        }
        List<Value> elements = collectionValue.getListValue().getValuesList();
        if (elements.isEmpty()) {
            return tri.constant(!"exists".equals(op));
        }

        PlanResourcesFilter.Expression.Builder combined = PlanResourcesFilter.Expression
                .newBuilder()
                .setOperator("exists".equals(op) ? "or" : "and");
        for (Value element : elements) {
            combined.addOperands(
                    substituteLambdaVariable(lambda.body(), lambda.varName(), element));
        }
        return walker.traverse(Operand.newBuilder().setExpression(combined).build(), scope);
    }

    /** {@code exists} or {@code all} over a list built from expressions, folded by {@link PlanWalker#overComputedList}. */
    private Predicate handleComputedList(String op, Operand listOperand, Operand lambdaOperand,
                                         Scope scope) {
        if (!"exists".equals(op) && !"all".equals(op)) {
            throw Refusals.unsupported(op + " over a list built from expressions is not"
                    + " supported: only exists() and all() fold into a flat filter");
        }
        ParsedLambda lambda = ParsedLambda.parse(lambdaOperand,
                op + " second operand must be a lambda",
                "lambda requires exactly 2 operands",
                "lambda variable must be a variable operand");
        List<Operand> elements = listOperand.getExpression().getOperandsList();
        List<Operand> bodies = elements.stream()
                .map(element -> substituteWithOperand(lambda.body(), lambda.varName(), element))
                .toList();
        return walker.overComputedList(elements, bodies, "exists".equals(op), scope);
    }

    private static boolean isTwoVariableLambda(Operand lambdaOperand) {
        return lambdaOperand.getNodeCase() == Operand.NodeCase.EXPRESSION
                && "lambda".equals(lambdaOperand.getExpression().getOperator())
                && lambdaOperand.getExpression().getOperandsCount() == 3
                && lambdaOperand.getExpression().getOperands(1).getNodeCase()
                        == Operand.NodeCase.VARIABLE
                && lambdaOperand.getExpression().getOperands(2).getNodeCase()
                        == Operand.NodeCase.VARIABLE;
    }

    /**
     * {@code list.exists(i, v, body)} and {@code list.all(i, v, body)} over a direct relation with a
     * {@linkplain AttributeMapping.Relation#withPositionField position field}, which {@code i} reads.
     * Anything else is refused.
     */
    private Predicate handleTwoVariableMacro(String op, Operand listOperand,
                                             Operand lambdaOperand, Scope scope) {
        List<Operand> lambdaOps = lambdaOperand.getExpression().getOperandsList();
        Operand body = lambdaOps.get(0);
        String indexVar = lambdaOps.get(1).getVariable();
        String elementVar = lambdaOps.get(2).getVariable();
        if (!"exists".equals(op) && !"all".equals(op)) {
            throw Refusals.unsupported("Two-variable " + op + " is not supported: only exists()"
                    + " and all() fold into a flat filter");
        }
        if (indexVar.equals(elementVar)) {
            throw Refusals.malformed("Two-variable lambda binds " + indexVar + " twice");
        }
        if (listOperand.getNodeCase() != Operand.NodeCase.VARIABLE) {
            throw Refusals.unsupported("Two-variable " + op + " requires a relation attribute");
        }
        // resolve() throws for an unmapped attribute, a map among them.
        if (!(scope.resolve(listOperand.getVariable()) instanceof Scope.ResolvedRelation ref)
                || ref.isChained() || ref.tail().positionField() == null
                || ref.tail().fields().containsKey(ref.tail().positionField())) {
            throw Refusals.unsupported("Two-variable " + op + " over "
                    + listOperand.getVariable() + " binds the element's index, which needs a"
                    + " direct Relation mapping that declares its position field"
                    + " (AttributeMapping.Relation#withPositionField): a JPA collection has no"
                    + " order a plan can name otherwise");
        }
        Operand position = Operand.newBuilder()
                .setVariable(elementVar + "." + ref.tail().positionField()).build();
        Operand rewritten = substituteWithOperand(body, indexVar, position);
        Operand element = Operand.newBuilder().setVariable(elementVar).build();
        PlanResourcesFilter.Expression.Builder lambda = PlanResourcesFilter.Expression
                .newBuilder().setOperator("lambda").addOperands(rewritten).addOperands(element);
        return handleCollectionOperator(op, List.of(listOperand,
                Operand.newBuilder().setExpression(lambda).build()), scope);
    }

    /** An element built from an expression, or an element index, can only be read directly. */
    private static Operand substituteWithOperand(Operand operand, String varName, Operand replacement) {
        return LambdaSubstitution.substitute(operand, varName, suffix -> {
            if (!suffix.isEmpty()) {
                throw Refusals.unsupported("Cannot resolve \"" + varName + suffix + "\": a field of a"
                        + " list element built from an expression, or of an element"
                        + " index, has no column");
            }
            return replacement;
        });
    }

    /** A lambda variable no plan names, bound to the element a positional read selects. */
    private static final String POSITIONAL_ELEMENT = "__cerbos_positional_element";

    /**
     * {@code R.attr.list[i] op v} over a relation with a position field, as
     * {@code list.exists(e, position(e) == i && e op v)}; {@code null} when no operand is such a read.
     */
    Predicate tryPositionalRead(String op, List<Operand> operands, Scope scope) {
        int readAt = -1;
        for (int i = 0; i < operands.size(); i++) {
            if (positionalRead(operands.get(i)) != null) {
                if (readAt >= 0) {
                    throw Refusals.unsupported(op + " between two positional list reads is not"
                            + " supported: each is a separate correlated element");
                }
                readAt = i;
            }
        }
        if (readAt < 0) {
            return null;
        }
        PlanResourcesFilter.Expression index = positionalRead(operands.get(readAt));
        Operand read = operands.get(readAt);
        String field = read.getExpression().getOperator().equals("get-field")
                ? read.getExpression().getOperands(1).getVariable() : null;
        String listVar = index.getOperands(0).getVariable();
        if (!(scope.resolve(listVar) instanceof Scope.ResolvedRelation ref)
                || ref.isChained() || ref.tail().positionField() == null) {
            throw Refusals.unsupported("Positional access into " + listVar + " requires a"
                    + " direct Relation mapping that declares its position field"
                    + " (AttributeMapping.Relation#withPositionField): a JPA collection has no"
                    + " order a plan can name otherwise");
        }
        Value position = index.getOperands(1).getValue();
        double at = position.getKindCase() == Value.KindCase.NUMBER_VALUE
                ? position.getNumberValue() : -1;
        if (at < 0 || at != Math.rint(at) || at > Integer.MAX_VALUE) {
            // A non-integral, negative or non-numeric index is a CEL error.
            return tri.unknown();
        }
        int atIndex = (int) at;
        String positionField = ref.tail().positionField();

        Operand element = Operand.newBuilder().setVariable(field == null
                ? POSITIONAL_ELEMENT : POSITIONAL_ELEMENT + "." + field).build();
        PlanResourcesFilter.Expression.Builder leaf = PlanResourcesFilter.Expression.newBuilder()
                .setOperator(op).addAllOperands(operands).setOperands(readAt, element);
        Operand body = Operand.newBuilder().setExpression(leaf).build();
        SubqueryBodyBuilder bodyBuilder = (sub, tailJoin, rebased) -> cb.and(
                cb.equal(tailJoin.get(positionField), atIndex),
                walker.traverse(body, Scope.lambda(tailJoin, sub, ref.tail(),
                        POSITIONAL_ELEMENT, rebased)));
        return walker.enterMacro(op, () -> tri.baseUnlessUnknown(
                macroScore(scope, ref,
                        subqueries.macroScoreSubquery(scope, ref, bodyBuilder, 2, 0), 2),
                () -> tri.not(subqueries.existsSubquery(scope, ref, (sub, tailJoin, rebased) ->
                        cb.equal(tailJoin.get(positionField), atIndex)))));
    }

    /** The {@code index(list, i)} {@code operand} reads, directly or under a get-field. */
    private static PlanResourcesFilter.Expression positionalRead(Operand operand) {
        if (operand.getNodeCase() != Operand.NodeCase.EXPRESSION) {
            return null;
        }
        PlanResourcesFilter.Expression e = operand.getExpression();
        if ("get-field".equals(e.getOperator()) && e.getOperandsCount() == 2
                && e.getOperands(1).getNodeCase() == Operand.NodeCase.VARIABLE) {
            PlanResourcesFilter.Expression inner = positionalRead(e.getOperands(0));
            return inner != null && "index".equals(e.getOperands(0).getExpression().getOperator())
                    ? inner : null;
        }
        return "index".equals(e.getOperator()) && e.getOperandsCount() == 2
                && e.getOperands(0).getNodeCase() == Operand.NodeCase.VARIABLE
                && e.getOperands(1).getNodeCase() == Operand.NodeCase.VALUE ? e : null;
    }

    /** The count of literal-list elements whose body holds, or NULL when any body is UNKNOWN. */
    static Expression<Long> literalStrictCount(CriteriaBuilder cb, TriPredicate tri,
                                               PlanWalker walker, Value list,
                                               ParsedLambda lambda, Scope scope) {
        if (list.getKindCase() != Value.KindCase.LIST_VALUE) {
            // CEL cannot iterate a scalar, so the planner cannot emit this.
            throw Refusals.malformed("a macro over a literal collection requires a list value");
        }
        Expression<Long> count = cb.literal(0L);
        for (Value element : list.getListValue().getValuesList()) {
            Operand body = substituteLambdaVariable(lambda.body(), lambda.varName(), element);
            count = cb.sum(count, tri.matchCount(() -> walker.traverse(body, scope)));
        }
        return count;
    }

    /** Substitutes a literal element or the value of the referenced field within it. */
    private static Operand substituteLambdaVariable(Operand operand, String varName, Value element) {
        return LambdaSubstitution.substitute(operand, varName, suffix -> {
            Value value = suffix.isEmpty() ? element
                    : resolveElementPath(varName + suffix, suffix.substring(1), element);
            return Operand.newBuilder().setValue(value).build();
        });
    }

    private static Value resolveElementPath(String fullRef, String path, Value element) {
        Value current = element;
        for (String segment : path.split("\\.")) {
            if (current.getKindCase() != Value.KindCase.STRUCT_VALUE
                    || !current.getStructValue().containsFields(segment)) {
                // CEL would error on this element, and the fold cannot express a
                // per-element error, so refuse.
                throw Refusals.unsupported("Cannot resolve \"" + fullRef
                        + "\": collection element has no field \"" + segment + "\"");
            }
            current = current.getStructValue().getFieldsOrThrow(segment);
        }
        return current;
    }
}
