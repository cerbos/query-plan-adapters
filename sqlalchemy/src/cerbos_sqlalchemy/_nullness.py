# Copyright 2021-2026 Zenauth Ltd.
# SPDX-License-Identifier: Apache-2.0

"""``IS NULL``, ``IS NOT NULL``, ``IS TRUE`` and ``IS FALSE`` over an expression of any shape.

SQLAlchemy gives ``NOT`` and ``IS`` the same precedence, so ``not_(x).is_(None)`` renders
``NOT x IS NULL``, which PostgreSQL reads as ``NOT (x IS NULL)``.
"""

import math
from typing import Any

from sqlalchemy import false, true
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.sql import operators
from sqlalchemy.sql.elements import (
    BinaryExpression,
    BindParameter,
    BooleanClauseList,
    Case,
    ClauseList,
    ColumnClause,
    False_,
    Grouping,
    Null,
    True_,
    TypeCoerce,
    UnaryExpression,
)
from sqlalchemy.sql.functions import FunctionElement
from sqlalchemy.sql.selectable import Exists

_COMPARISONS = frozenset(
    {
        operators.eq,
        operators.ne,
        operators.lt,
        operators.le,
        operators.gt,
        operators.ge,
        operators.in_op,
        operators.not_in_op,
    }
)
_NULL_TESTS = frozenset({operators.is_, operators.is_not})


def _grouped(expression: Any) -> Any:
    if isinstance(
        expression, (ColumnClause, InstrumentedAttribute, Grouping, BindParameter, Null)
    ):
        return expression
    if hasattr(expression, "self_group"):
        return Grouping(expression)
    return expression


def is_null(expression: Any) -> Any:
    return _grouped(expression).is_(None)


def is_not_null(expression: Any) -> Any:
    return _grouped(expression).isnot(None)


def is_value(expression: Any, value: bool) -> Any:
    """``expression IS TRUE`` or ``IS FALSE``: never NULL, and FALSE where it is NULL."""
    return _grouped(expression).is_(true() if value else false())


def _plain(value: Any) -> bool:
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, (list, tuple)):
        return bool(value) and all(_plain(member) for member in value)
    return isinstance(value, (str, bool, int))


def _guarded_column(expression: Any) -> Any:
    """The column ``expression`` tests as ``column IS NOT NULL``, or None."""
    while isinstance(expression, Grouping):
        expression = expression.element
    if (
        isinstance(expression, BinaryExpression)
        and expression.operator is operators.is_not
        and isinstance(expression.right, Null)
        and isinstance(expression.left, ColumnClause)
    ):
        return expression.left
    return None


def _operand_never_null(expression: Any, known: tuple[Any, ...]) -> bool:
    if isinstance(expression, (Grouping, TypeCoerce)):
        inner = (
            expression.element
            if isinstance(expression, Grouping)
            else expression.clause
        )
        return _operand_never_null(inner, known)
    if isinstance(expression, FunctionElement):
        clauses = list(expression.clauses)
        return (
            expression.name.startswith("cerbos_exact")
            and len(clauses) == 1
            and _operand_never_null(clauses[0], known)
        )
    if isinstance(expression, BindParameter):
        return expression.callable is None and _plain(expression.value)
    if isinstance(expression, ClauseList) and not isinstance(
        expression, BooleanClauseList
    ):
        clauses = list(expression.clauses)
        return bool(clauses) and all(_operand_never_null(c, known) for c in clauses)
    if isinstance(expression, ColumnClause):
        return getattr(expression, "nullable", None) is False or any(
            expression.compare(column) for column in known
        )
    return False


def _reads(expression: Any, column: Any) -> bool:
    if hasattr(column, "__clause_element__"):
        column = column.__clause_element__()
    while True:
        if isinstance(expression, Grouping):
            expression = expression.element
        elif isinstance(expression, TypeCoerce):
            expression = expression.clause
        elif (
            isinstance(expression, FunctionElement)
            and expression.name.startswith("cerbos_exact")
            and len(list(expression.clauses)) == 1
        ):
            (expression,) = expression.clauses
        else:
            return hasattr(expression, "compare") and expression.compare(column)


def null_when_null(predicate: Any, column: Any) -> bool:
    """Whether ``predicate`` is a plain ``column IN (...)`` over a non-empty list, which is
    already SQL NULL whenever ``column`` is, so a ``CASE WHEN column IS NOT NULL`` guard around
    it changes nothing but hides the column's index."""
    while isinstance(predicate, Grouping):
        predicate = predicate.element
    if (
        isinstance(predicate, FunctionElement)
        and predicate.name == "cerbos_prefiltered"
    ):
        # (column IN (...) AND exact): the prefilter is NULL with the column too.
        return null_when_null(list(predicate.clauses)[-1], column)
    if not (
        isinstance(predicate, BinaryExpression)
        and predicate.operator is operators.in_op
        and _reads(predicate.left, column)
    ):
        return False
    members = predicate.right
    while isinstance(members, Grouping):
        members = members.element
    if isinstance(members, BindParameter):
        return bool(members.expanding and members.callable is None and members.value)
    return len(getattr(members, "clauses", ())) > 0


def never_null(expression: Any, known: tuple[Any, ...] = ()) -> bool:
    """Whether a predicate is proven never to be SQL NULL: comparisons and ``IN`` over NOT NULL
    columns and bound non-null constants, ``IS [NOT] NULL``, and ``AND`` / ``OR`` / ``NOT`` of
    those. A conjunct after ``column IS NOT NULL`` may read that column. ``EXISTS`` and
    ``IS [NOT] TRUE`` / ``FALSE`` are never NULL whatever they read. Anything else proves
    nothing.
    """
    if isinstance(expression, Grouping):
        return never_null(expression.element, known)
    if isinstance(expression, (True_, False_, Exists)):
        return True
    if isinstance(expression, BooleanClauseList):
        conjunction = expression.operator is operators.and_
        for clause in expression.clauses:
            if not never_null(clause, known):
                return False
            guarded = _guarded_column(clause) if conjunction else None
            if guarded is not None:
                known = (*known, guarded)
        return True
    if isinstance(expression, UnaryExpression):
        return expression.operator is operators.inv and never_null(
            expression.element, known
        )
    if isinstance(expression, Case):
        if expression.value is not None or expression.else_ is not None:
            return False
        if len(expression.whens) != 1:
            return False
        condition, result = expression.whens[0]
        guarded = _guarded_column(condition)
        return (
            guarded is not None
            and _operand_never_null(guarded, known)
            and never_null(result, known)
        )
    if isinstance(expression, BinaryExpression):
        if expression.operator in _NULL_TESTS:
            return isinstance(expression.right, (Null, True_, False_))
        return (
            expression.operator in _COMPARISONS
            and _operand_never_null(expression.left, known)
            and _operand_never_null(expression.right, known)
        )
    return False
