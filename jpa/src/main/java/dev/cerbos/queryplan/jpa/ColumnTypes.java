/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.jpa;

import jakarta.persistence.criteria.Path;
import jakarta.persistence.metamodel.Bindable;
import jakarta.persistence.metamodel.PluralAttribute;
import jakarta.persistence.metamodel.SingularAttribute;
import jakarta.persistence.metamodel.Type;

import java.math.BigDecimal;
import java.util.Set;

/**
 * The attribute types the adapter can compare as CEL compares the value the PDP received.
 *
 * <p>An enum, {@code UUID} or {@code Character} reaches the PDP as a string the adapter cannot
 * know, and a {@code Float} widened or rounded, so a column of any type outside this set is
 * refused wherever the plan reads it.
 */
final class ColumnTypes {

    private static final Set<Class<?>> SUPPORTED = Set.of(
            String.class,
            Boolean.class, boolean.class,
            Byte.class, byte.class,
            Short.class, short.class,
            Integer.class, int.class,
            Long.class, long.class,
            Double.class, double.class,
            BigDecimal.class);

    private ColumnTypes() {
    }

    /** {@code path}, or a refusal if it is a basic attribute of a type the adapter cannot compare. */
    static Path<?> requireSupported(Path<?> path, String attribute) {
        Class<?> type = path.getJavaType();
        if (!isBasic(path) || SUPPORTED.contains(type) || PlanValues.isTemporal(type)) {
            return path;
        }
        throw Refusals.unmapped("JPA attribute " + attribute + " is mapped to a column of type "
                + type.getName() + ", which the adapter cannot compare as CEL compares the value "
                + "the PDP received. Supported types are String, Boolean, Byte, Short, Integer, "
                + "Long, Double, BigDecimal and date-time types; map a String view of the column "
                + "instead.");
    }

    /** Whether {@code path} holds a basic value rather than an entity or embeddable. */
    private static boolean isBasic(Path<?> path) {
        Bindable<?> model = path.getModel();
        if (model instanceof SingularAttribute<?, ?> singular) {
            return singular.getType().getPersistenceType() == Type.PersistenceType.BASIC;
        }
        if (model instanceof PluralAttribute<?, ?, ?> plural) {
            return plural.getElementType().getPersistenceType() == Type.PersistenceType.BASIC;
        }
        return false;
    }
}
