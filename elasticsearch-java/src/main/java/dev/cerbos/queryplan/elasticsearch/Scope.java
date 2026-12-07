/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.elasticsearch;

import java.util.Map;

/**
 * Resolves a plan variable to an Elasticsearch field. At the top level the caller's field map is
 * used; inside a lambda, {@code t.name} becomes {@code <nested path>.name}.
 */
sealed interface Scope permits Scope.Root, Scope.Lambda {

    /**
     * The Elasticsearch field {@code variable} refers to in this scope.
     *
     * @throws UnmappedAttributeException at the top level, when the field map does not name it
     * @throws UnsupportedPlanShapeException inside a lambda, when it reads a request attribute
     * @throws MalformedPlanException inside a lambda, when it starts with neither the lambda
     *         variable nor {@code request.}
     */
    String field(String variable);

    record Root(Map<String, String> fieldMap) implements Scope {
        @Override
        public String field(String variable) {
            String field = fieldMap.get(variable);
            if (field == null && variable.startsWith("request.principal.")) {
                throw Refusals.unsupported("The plan leaves " + variable
                        + " unresolved: the planner did not fold it into a value, and a principal attribute is not a field of any document");
            }
            if (field == null) {
                throw Refusals.unmapped("Unknown attribute: " + variable);
            }
            return field;
        }
    }

    /** A lambda body: {@code <lambdaVariable>.<suffix>} maps to {@code <nestedPath>.<suffix>}. */
    record Lambda(String nestedPath, String lambdaVariable) implements Scope {
        @Override
        public String field(String variable) {
            String prefix = lambdaVariable + ".";
            if (!variable.startsWith(prefix) && variable.startsWith("request.")) {
                throw Refusals.unsupported("Variable '" + variable + "' inside the lambda over "
                        + nestedPath + " reads outside the element: a nested query sees only "
                        + "the element's own fields");
            }
            if (!variable.startsWith(prefix)) {
                throw Refusals.malformed("Variable '" + variable
                        + "' does not start with lambda variable '" + lambdaVariable + "'");
            }
            return nestedPath + "." + variable.substring(prefix.length());
        }
    }
}
