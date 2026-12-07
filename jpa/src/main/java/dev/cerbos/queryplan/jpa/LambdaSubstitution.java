/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.jpa;

import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter.Expression;
import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter.Expression.Operand;

import com.google.protobuf.Value;

import java.util.List;
import java.util.Set;
import java.util.function.Function;

/** Substitutes reads of a bound lambda variable in a plan expression. */
final class LambdaSubstitution {
    private static final Set<String> LAMBDA_BINDING_OPERATORS =
            Set.of("exists", "exists_one", "all", "filter", "map", "except");

    private LambdaSubstitution() {}

    /**
     * Rewrites every read of {@code varName} ({@code var} or {@code var.f}) with
     * {@code replace.apply(suffix)}, where the suffix is empty or starts with a dot. A nested
     * macro that rebinds the name shadows it, so only its collection operand is rewritten.
     */
    static Operand substitute(Operand operand, String varName, Function<String, Operand> replace) {
        switch (operand.getNodeCase()) {
            case VARIABLE -> {
                String name = operand.getVariable();
                if (name.equals(varName)) {
                    return replace.apply("");
                }
                if (name.startsWith(varName + ".")) {
                    return replace.apply(name.substring(varName.length()));
                }
                return operand;
            }
            case EXPRESSION -> {
                Expression expr = operand.getExpression();
                List<Operand> ops = expr.getOperandsList();
                Expression.Builder rebuilt = expr.toBuilder();
                boolean shadows = LAMBDA_BINDING_OPERATORS.contains(expr.getOperator()) && ops.size() == 2
                        && bindsVariable(ops.get(1), varName);
                int count = shadows ? 1 : ops.size();
                for (int i = 0; i < count; i++) {
                    rebuilt.setOperands(i, substitute(ops.get(i), varName, replace));
                }
                Operand folded = foldStringMatch(rebuilt);
                return folded != null ? folded : Operand.newBuilder().setExpression(rebuilt).build();
            }
            default -> {
                return operand;
            }
        }
    }

    /** Substitution can leave {@code "ab".contains("a")}, which the planner would have folded. */
    private static Operand foldStringMatch(Expression.Builder expr) {
        StringMatch match = StringMatch.of(expr.getOperator());
        if (match == null || expr.getOperandsCount() != 2
                || !(stringValue(expr.getOperands(0)) instanceof String haystack)
                || !(stringValue(expr.getOperands(1)) instanceof String needle)) {
            return null;
        }
        boolean result = switch (match) {
            case CONTAINS -> haystack.contains(needle);
            case STARTS_WITH -> haystack.startsWith(needle);
            case ENDS_WITH -> haystack.endsWith(needle);
        };
        return Operand.newBuilder().setValue(Value.newBuilder().setBoolValue(result)).build();
    }

    private static Object stringValue(Operand o) {
        return o.getNodeCase() == Operand.NodeCase.VALUE
                && o.getValue().getKindCase() == Value.KindCase.STRING_VALUE
                ? o.getValue().getStringValue() : null;
    }

    private static boolean bindsVariable(Operand lambdaOperand, String varName) {
        if (lambdaOperand.getNodeCase() != Operand.NodeCase.EXPRESSION
                || !"lambda".equals(lambdaOperand.getExpression().getOperator())) {
            return false;
        }
        List<Operand> ops = lambdaOperand.getExpression().getOperandsList();
        return ops.subList(1, ops.size()).stream().anyMatch(v ->
                v.getNodeCase() == Operand.NodeCase.VARIABLE && varName.equals(v.getVariable()));
    }
}
