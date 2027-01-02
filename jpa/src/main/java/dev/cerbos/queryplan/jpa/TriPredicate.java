/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.jpa;

import jakarta.persistence.criteria.CriteriaBuilder;
import jakarta.persistence.criteria.Expression;
import jakarta.persistence.criteria.Predicate;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Three-valued predicate helpers. A CEL error makes Cerbos deny, so the SQL counterpart must
 * be UNKNOWN, not FALSE: {@code NOT(UNKNOWN)} stays UNKNOWN, while {@code NOT(FALSE)} would
 * return rows the PDP denies.
 *
 * <p>Two Hibernate 6 rules are enforced here:
 * <ul>
 *   <li>All negation goes through {@link #not}. Hibernate 6 negation is stateful, so
 *       {@code cb.not(cb.not(p))} still renders one {@code NOT}; wrapping the operand in a
 *       one-element conjunction gives each negation a fresh node. Do not call {@code cb.not}
 *       anywhere else.</li>
 *   <li>A predicate node must not be used in both polarities. Methods that need an input
 *       more than once take a {@link Supplier Supplier&lt;Predicate&gt;} and build it fresh
 *       each time.</li>
 * </ul>
 *
 * <p>Reading a predicate's three states takes it once per polarity, so a predicate built from
 * others would double with every level of nesting. A predicate that holds other conditions
 * therefore also records its <em>score</em>: one integer expression that is {@link #TRUE},
 * {@link #FALSE} or {@link #UNKNOWN} and never NULL. {@link #byTruth} reads a recorded score
 * instead of the predicate, so each condition is rendered once however deep it sits. Use the
 * predicate or its score, never both.
 */
final class TriPredicate {

    /** The scores: {@code AND} is their least, {@code OR} their greatest, {@code NOT} is {@code 2 - score}. */
    static final int TRUE = 2;
    static final int UNKNOWN = 1;
    static final int FALSE = 0;

    private final CriteriaBuilder cb;
    private final Map<Predicate, Supplier<Expression<Integer>>> scores = new IdentityHashMap<>();

    TriPredicate(CriteriaBuilder cb) {
        this.cb = cb;
    }

    /**
     * A constant SQL UNKNOWN ({@code 1 = NULL}). It absorbs in AND/OR the way a CEL error does,
     * and its negation is also UNKNOWN.
     */
    /** The predicate that is {@code result} on every row. */
    Predicate constant(boolean result) {
        return result ? cb.conjunction() : cb.disjunction();
    }

    Predicate unknown() {
        return cb.equal(cb.literal(1), cb.nullLiteral(Integer.class));
    }

    /**
     * {@code cb.not(cb.and(p))}; see the class Javadoc. Callers must not also use {@code p}
     * un-negated.
     */
    Predicate not(Predicate p) {
        Predicate negated = cb.not(cb.and(p));
        Supplier<Expression<Integer>> score = scores.get(p);
        return score == null ? negated : scored(negated, () -> cb.diff(TRUE, score.get()));
    }

    /** Records {@code score} as the score of {@code p}, which must be TRUE, FALSE and UNKNOWN on the same rows. */
    Predicate scored(Predicate p, Supplier<Expression<Integer>> score) {
        scores.put(p, score);
        return p;
    }

    /** The predicate that is TRUE, FALSE or UNKNOWN as {@code score} says, which it records. */
    private Predicate ofScore(Expression<Integer> score) {
        return scored(cb.equal(cb.nullif(score, UNKNOWN), TRUE), () -> score);
    }

    /**
     * Completes {@code choice}, which must already hold a branch, with {@code whenTrue},
     * {@code whenFalse} or {@code whenUnknown} by the state of {@code body}. A body with a
     * recorded score is rendered once; any other is rendered once per polarity.
     */
    <R> Expression<R> byTruth(CriteriaBuilder.Case<R> choice, Supplier<Predicate> body,
                              R whenTrue, R whenFalse, R whenUnknown) {
        Predicate built = body.get();
        Supplier<Expression<Integer>> score = scores.get(built);
        if (score == null) {
            return choice.when(built, whenTrue).when(not(body.get()), whenFalse)
                    .otherwise(whenUnknown);
        }
        return choice.otherwise(cb.<Integer, R>selectCase(score.get())
                .when(TRUE, whenTrue).when(FALSE, whenFalse).otherwise(whenUnknown));
    }

    /** 1 or 0 as {@code body} is TRUE or FALSE, and NULL when it is UNKNOWN. */
    Expression<Long> matchCount(Supplier<Predicate> body) {
        Predicate built = body.get();
        Supplier<Expression<Integer>> score = scores.get(built);
        Expression<Long> unknown = cb.nullLiteral(Long.class);
        return score == null
                ? cb.<Long>selectCase().when(built, 1L).when(not(body.get()), 0L).otherwise(unknown)
                : cb.<Integer, Long>selectCase(score.get())
                        .when(TRUE, 1L).when(FALSE, 0L).otherwise(unknown);
    }

    /** {@link #TRUE}, {@link #FALSE} or {@link #UNKNOWN} by the state of {@code body}; never NULL. */
    private Expression<Integer> score(Supplier<Predicate> body) {
        Predicate built = body.get();
        Supplier<Expression<Integer>> score = scores.get(built);
        return score != null ? score.get() : cb.<Integer>selectCase()
                .when(built, TRUE).when(not(body.get()), FALSE).otherwise(UNKNOWN);
    }

    /**
     * {@code count op n}, UNKNOWN when {@code count} is NULL. {@code count} is a count of
     * elements whose bodies may hold other conditions, so the comparison records a score that
     * reads it once: the sign of {@code count - n}, or 2 when there is none.
     */
    Predicate compare(String op, Expression<Long> count, long n) {
        List<Integer> holds = switch (op) {
            case "eq" -> List.of(0);
            case "ne" -> List.of(-1, 1);
            case "lt" -> List.of(-1);
            case "le" -> List.of(-1, 0);
            case "gt" -> List.of(1);
            case "ge" -> List.of(0, 1);
            default -> throw Refusals.internal("Unsupported comparison operator: " + op);
        };
        return scored(LeafTranslator.compare(cb, op, count, n), () -> {
            CriteriaBuilder.SimpleCase<Integer, Integer> score = cb.<Integer, Integer>selectCase(
                    cb.coalesce(cb.sign(cb.diff(count, n)), 2)).when(2, UNKNOWN);
            holds.forEach(sign -> score.when(sign, TRUE));
            return score.otherwise(FALSE);
        });
    }

    /** {@code AND} of the parts. It records a score when a part does, so nesting stays linear. */
    Predicate and(List<Supplier<Predicate>> parts) {
        return junction(parts, true);
    }

    /** {@code OR} of the parts; see {@link #and}. */
    Predicate or(List<Supplier<Predicate>> parts) {
        return junction(parts, false);
    }

    private Predicate junction(List<Supplier<Predicate>> parts, boolean all) {
        List<Predicate> built = parts.stream().map(Supplier::get).toList();
        Predicate[] operands = built.toArray(Predicate[]::new);
        Predicate joined = all ? cb.and(operands) : cb.or(operands);
        // Read before `joined` is recorded: a one-operand junction may be its operand.
        List<Supplier<Expression<Integer>>> recorded = built.stream().map(scores::get).toList();
        if (recorded.stream().allMatch(Objects::isNull)) {
            return joined;
        }
        return scored(joined, () -> {
            List<Expression<Integer>> each = new ArrayList<>();
            for (int i = 0; i < parts.size(); i++) {
                each.add(recorded.get(i) != null ? recorded.get(i).get() : score(parts.get(i)));
            }
            return each.size() == 1 ? each.get(0) : cb.function(all ? "least" : "greatest",
                    Integer.class, each.toArray(Expression[]::new));
        });
    }

    /** The recorded score of {@code built}, or the score of a fresh {@code rebuild}. */
    private Expression<Integer> scoreOf(Predicate built, Supplier<Predicate> rebuild) {
        Supplier<Expression<Integer>> score = scores.get(built);
        return score != null ? score.get() : score(rebuild);
    }

    /** {@code body OR NOT body}: TRUE when {@code body} is TRUE or FALSE, UNKNOWN otherwise. */
    Predicate determined(Supplier<Predicate> body) {
        Predicate built = body.get();
        Supplier<Expression<Integer>> score = scores.get(built);
        return score == null ? cb.or(built, not(body.get()))
                : ofScore(cb.<Integer, Integer>selectCase(score.get())
                        .when(UNKNOWN, UNKNOWN).otherwise(TRUE));
    }

    /** Records the score of {@code p}, which must never be UNKNOWN: it is read once. */
    Predicate neverUnknown(Predicate p) {
        return scored(p, () -> cb.<Integer>selectCase().when(p, TRUE).otherwise(FALSE));
    }

    /**
     * The CEL ternary {@code if(c, a, b)}:
     *
     * <pre>{@code (c AND then) OR (NOT c AND else) OR NOT(c OR NOT c)}</pre>
     *
     * The third arm is UNKNOWN when {@code c} is UNKNOWN, so the row stays excluded under
     * negation, as the CEL error would deny it. Without it the predicate could be FALSE and
     * {@code NOT} would flip it to TRUE.
     *
     * <p>That spells {@code c} four times, so a condition that records a score is read through
     * it instead: {@code CASE score(c) WHEN 2 THEN score(then) WHEN 0 THEN score(else) ELSE 1 END}.
     */
    Predicate ternary(Supplier<Predicate> condition,
                      Supplier<Predicate> thenBranch,
                      Supplier<Predicate> elseBranch) {
        Predicate c = condition.get();
        Predicate a = thenBranch.get();
        Predicate b = elseBranch.get();
        Supplier<Expression<Integer>> score = () -> cb.<Integer, Integer>selectCase(
                        scoreOf(c, condition))
                .when(TRUE, scoreOf(a, thenBranch))
                .when(FALSE, scoreOf(b, elseBranch))
                .otherwise(UNKNOWN);
        if (scores.containsKey(c)) {
            // The condition holds other conditions: read it once.
            return ofScore(score.get());
        }
        return scored(cb.or(cb.and(c, a), cb.and(not(condition.get()), b),
                unknownWhenUnknown(condition)), score);
    }

    /** {@code NOT(c OR NOT c)}: UNKNOWN when {@code condition} is UNKNOWN, FALSE otherwise. */
    private Predicate unknownWhenUnknown(Supplier<Predicate> condition) {
        return not(determined(condition));
    }

    /**
     * {@code (base AND NOT unknownWitness) OR (unknownWitness AND UNKNOWN)}: {@code base} when
     * the witness is FALSE, UNKNOWN when it is TRUE, even if {@code base} is TRUE.
     * {@code unknownWitness} must be two-valued.
     */
    Predicate baseUnlessUnknown(Predicate base, Supplier<Predicate> unknownWitness) {
        Predicate guarded = cb.or(
                cb.and(base, not(unknownWitness.get())),
                cb.and(unknownWitness.get(), unknown()));
        Supplier<Expression<Integer>> score = scores.get(base);
        return score == null ? guarded : scored(guarded, () -> cb.<Integer>selectCase()
                .when(unknownWitness.get(), UNKNOWN).otherwise(score.get()));
    }
}
