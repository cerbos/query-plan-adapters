/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.elasticsearch;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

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
    record Lambda(String nestedPath, String lambdaVariable, Set<String> outerVariables) implements Scope {

        /** The scope of a macro over {@code nestedPath} entered from {@code enclosing}. */
        static Lambda within(Scope enclosing, String nestedPath, String lambdaVariable) {
            Set<String> outer = new HashSet<>();
            if (enclosing instanceof Lambda parent) {
                outer.addAll(parent.outerVariables());
                outer.add(parent.lambdaVariable());
            }
            return new Lambda(nestedPath, lambdaVariable, Set.copyOf(outer));
        }

        @Override
        public String field(String variable) {
            String prefix = lambdaVariable + ".";
            int dot = variable.indexOf('.');
            if (!variable.startsWith(prefix) && dot > 0 && outerVariables.contains(variable.substring(0, dot))) {
                throw Refusals.unsupported("Variable '" + variable + "' inside the lambda over "
                        + nestedPath + " reads an enclosing macro's element: a nested query sees "
                        + "only its own element's fields");
            }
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
