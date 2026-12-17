/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.jpa;

import com.google.protobuf.Value;
import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter.Expression.Operand;
import jakarta.persistence.criteria.Path;
import jakarta.persistence.metamodel.Attribute;
import jakarta.persistence.metamodel.SingularAttribute;

import java.util.List;

/**
 * Proves a lambda body can never be UNKNOWN: {@code ==}, {@code !=} and {@code in} between a
 * string attribute of the element that is not optional and string constants, under
 * {@code &&}, {@code ||} and {@code !}. Anything else proves nothing.
 */
final class NeverNullBody {

    private NeverNullBody() {}

    /** With a null {@code element} only the plan's shape is checked. */
    static boolean holds(Operand body, String lambdaVar, Scope element, LeafTranslator leaf) {
        if (body.getNodeCase() != Operand.NodeCase.EXPRESSION) {
            return false;
        }
        String op = body.getExpression().getOperator();
        List<Operand> operands = body.getExpression().getOperandsList();
        return switch (op) {
            case "and", "or" -> !operands.isEmpty()
                    && operands.stream().allMatch(o -> holds(o, lambdaVar, element, leaf));
            case "not" -> operands.size() == 1 && holds(operands.get(0), lambdaVar, element, leaf);
            case "eq", "ne" -> operands.size() == 2 && !leaf.overridden(op)
                    && (compares(operands.get(0), operands.get(1), false, lambdaVar, element)
                            || compares(operands.get(1), operands.get(0), false, lambdaVar, element));
            case "in" -> operands.size() == 2 && !leaf.overridden(op)
                    && compares(operands.get(0), operands.get(1), true, lambdaVar, element);
            default -> false;
        };
    }

    private static boolean compares(Operand field, Operand constant, boolean list,
                                    String lambdaVar, Scope element) {
        if (field.getNodeCase() != Operand.NodeCase.VARIABLE
                || constant.getNodeCase() != Operand.NodeCase.VALUE
                || !field.getVariable().startsWith(lambdaVar + ".")) {
            return false;
        }
        Value value = constant.getValue();
        boolean strings = list
                ? value.getKindCase() == Value.KindCase.LIST_VALUE
                        && value.getListValue().getValuesCount() > 0
                        && value.getListValue().getValuesList().stream()
                                .allMatch(v -> v.getKindCase() == Value.KindCase.STRING_VALUE)
                : value.getKindCase() == Value.KindCase.STRING_VALUE;
        return strings && (element == null || requiredString(field.getVariable(), element));
    }

    private static boolean requiredString(String variable, Scope element) {
        if (ObjectAttributeTranslator.isObject(element, variable)
                || !(element.resolve(variable) instanceof Scope.ResolvedScalar scalar)
                || !(scalar.mapping() instanceof AttributeMapping.Field)) {
            return false;
        }
        Path<?> path = scalar.path();
        return path.getParentPath() == element.from()
                && String.class.equals(path.getJavaType())
                && path.getModel() instanceof SingularAttribute<?, ?> attribute
                && attribute.getPersistentAttributeType() == Attribute.PersistentAttributeType.BASIC
                && (attribute.isId() || !attribute.isOptional());
    }
}
