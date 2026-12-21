/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.jpa;

import jakarta.persistence.Column;
import jakarta.persistence.criteria.Path;
import jakarta.persistence.metamodel.Attribute;
import jakarta.persistence.metamodel.Bindable;
import jakarta.persistence.metamodel.PluralAttribute;
import jakarta.persistence.metamodel.SingularAttribute;
import jakarta.persistence.metamodel.Type;

import java.lang.annotation.Annotation;
import java.lang.reflect.AnnotatedElement;
import java.math.BigDecimal;
import java.sql.Types;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The attribute types the adapter can compare as CEL compares the value the PDP received.
 *
 * <p>An enum, {@code UUID} or {@code Character} reaches the PDP as a string the adapter cannot
 * know, and a {@code Float} widened or rounded, so a column of any type outside this set is
 * refused wherever the plan reads it.
 */
final class ColumnTypes {

    private static final Pattern FIXED_CHAR =
            Pattern.compile("\\s*(n?char|national\\s+char|n?character)\\b(?!\\s+varying)",
                    Pattern.CASE_INSENSITIVE);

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
        if (isBasic(path) && declaresFixedWidthChar(path)) {
            throw Refusals.unmapped("JPA attribute " + attribute + " is declared as a fixed-width"
                    + " CHAR column, which pads its value with spaces: the database compares and"
                    + " measures it without the padding, while the PDP received it padded. Map a"
                    + " VARCHAR column instead.");
        }
        if (!isBasic(path) || SUPPORTED.contains(type) || PlanValues.isTemporal(type)) {
            return path;
        }
        throw Refusals.unmapped("JPA attribute " + attribute + " is mapped to a column of type "
                + type.getName() + ", which the adapter cannot compare as CEL compares the value "
                + "the PDP received. Supported types are String, Boolean, Byte, Short, Integer, "
                + "Long, Double, BigDecimal and date-time types; map a String view of the column "
                + "instead.");
    }

    /**
     * Whether the attribute declares a {@code char(n)} column, through {@code columnDefinition} or
     * Hibernate's {@code @JdbcTypeCode(SqlTypes.CHAR)}. A column the schema alone makes CHAR is
     * invisible here; see the README, "Column types".
     */
    private static boolean declaresFixedWidthChar(Path<?> path) {
        if (!(path.getModel() instanceof Attribute<?, ?> attribute)
                || !(attribute.getJavaMember() instanceof AnnotatedElement member)) {
            return false;
        }
        Column column = member.getAnnotation(Column.class);
        if (column != null && FIXED_CHAR.matcher(column.columnDefinition()).lookingAt()) {
            return true;
        }
        for (Annotation a : member.getAnnotations()) {
            if (a.annotationType().getName().equals("org.hibernate.annotations.JdbcTypeCode")) {
                try {
                    int code = (int) a.annotationType().getMethod("value").invoke(a);
                    return code == Types.CHAR || code == Types.NCHAR;
                } catch (ReflectiveOperationException e) {
                    return false;
                }
            }
        }
        return false;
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
