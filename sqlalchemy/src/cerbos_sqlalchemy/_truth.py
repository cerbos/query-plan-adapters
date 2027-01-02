# Copyright 2021-2027 Zenauth Ltd.
# SPDX-License-Identifier: Apache-2.0

"""One truth value of a three-valued condition, as a condition of its own.

A collection macro whose body can be SQL NULL (a CEL error) is TRUE, FALSE or NULL itself,
so it renders as a ``CASE`` over witness subqueries. An enclosing macro has to ask of that
``CASE`` both whether it is TRUE and whether it is NULL. Asking the whole ``CASE`` twice
doubles the SQL at every level of nesting, so the ``CASE`` carries the condition for each
outcome and ``side`` reads one of them through ``AND``, ``OR`` and ``NOT``.
"""

from collections.abc import Iterator
from typing import Any

from sqlalchemy import and_, case, false, not_, or_, true
from sqlalchemy.sql import operators
from sqlalchemy.sql.elements import (
    BooleanClauseList,
    Case,
    ClauseElement,
    Grouping,
    UnaryExpression,
)
from sqlalchemy.sql.selectable import Exists, Subquery
from sqlalchemy.sql.visitors import iterate

from cerbos_sqlalchemy._nullness import is_value, never_null

_NEGATIONS = frozenset({operators.inv, operators.is_false})


class ThreeValued(Case):
    """A ``CASE`` that is TRUE exactly where ``when_true`` holds, FALSE exactly where
    ``when_false`` holds, and NULL elsewhere. Neither condition is ever NULL."""

    inherit_cache = True

    def __init__(
        self, when_true: Any, when_false: Any, *whens: Any, else_: Any = None
    ) -> None:
        super().__init__(*whens, else_=else_)
        self.when_true = when_true
        self.when_false = when_false


def _bare(expression: Any) -> Any:
    while True:
        if isinstance(expression, Grouping) or (
            isinstance(expression, UnaryExpression)
            and expression.operator is operators.is_true
        ):
            expression = expression.element
        else:
            return expression


def _negated(expression: Any) -> Any:
    """The operand of a ``NOT``, or None."""
    if isinstance(expression, UnaryExpression) and expression.operator in _NEGATIONS:
        return expression.element
    return None


def negate(condition: Any) -> Any:
    """``NOT condition``, cancelling a ``NOT`` already there."""
    bare = _bare(condition)
    if isinstance(bare, UnaryExpression) and bare.operator is operators.inv:
        return bare.element
    return not_(condition)


def leaves(expression: Any) -> Iterator[Any]:
    """The conditions under ``expression``'s AND, OR and NOT that ``side`` reads whole."""
    expression = _bare(expression)
    if isinstance(expression, ThreeValued):
        return
    operand = _negated(expression)
    if operand is not None:
        yield from leaves(operand)
    elif isinstance(expression, BooleanClauseList):
        for clause in expression.clauses:
            yield from leaves(clause)
    else:
        yield expression


def reads_three_valued(expression: Any) -> bool:
    """Whether ``side`` finds a ``ThreeValued`` under ``expression``'s AND, OR and NOT."""
    expression = _bare(expression)
    if isinstance(expression, ThreeValued):
        return True
    operand = _negated(expression)
    if operand is not None:
        return reads_three_valued(operand)
    if isinstance(expression, BooleanClauseList):
        return any(reads_three_valued(clause) for clause in expression.clauses)
    return False


def side(expression: Any, value: bool, *, exact: bool = False) -> Any:
    """A condition that is TRUE exactly where ``expression`` is ``value``.

    Elsewhere it is FALSE when ``exact``, so it can be negated, and FALSE or NULL when not,
    which a ``WHERE`` reads alike and which leaves a plain comparison its index.
    """
    if not reads_three_valued(expression):
        if not exact or never_null(expression):
            return expression if value else not_(expression)
        return is_value(expression, value)
    expression = _bare(expression)
    if isinstance(expression, ThreeValued):
        return expression.when_true if value else expression.when_false
    operand = _negated(expression)
    if operand is not None:
        return side(operand, not value, exact=exact)
    # AND is TRUE where every clause is and FALSE where any clause is; OR is its dual.
    every = (expression.operator is operators.and_) == value
    return (and_ if every else or_)(
        *(side(clause, value, exact=exact) for clause in expression.clauses)
    )


def constant(value: bool) -> Any:
    return true() if value else false()


def holds_macro(expression: Any) -> bool:
    """Whether ``expression`` reads an ``EXISTS`` or a derived table: what a collection
    macro over a related table renders, however deep the macros nested inside it go."""
    if hasattr(expression, "__clause_element__"):
        expression = expression.__clause_element__()
    return isinstance(expression, ClauseElement) and any(
        isinstance(node, (Exists, Subquery)) for node in iterate(expression)
    )


def conditional(condition: Any, then_value: Any, else_value: Any) -> Any:
    """``then_value`` where ``condition`` is TRUE, ``else_value`` where it is FALSE, and NULL
    where it is NULL. A condition that holds a macro is written once."""
    if holds_macro(condition):
        return case((true(), then_value), (false(), else_value), value=condition)
    return case((condition, then_value), (not_(condition), else_value))
