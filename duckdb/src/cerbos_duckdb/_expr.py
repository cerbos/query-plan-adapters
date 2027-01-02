# Copyright 2021-2026 Zenauth Ltd.
# SPDX-License-Identifier: Apache-2.0

"""The SQL expression tree the translator builds and the renderer spells for DuckDB."""

import enum
from collections.abc import Callable, Container
from dataclasses import dataclass, fields
from typing import Any

from cerbos_duckdb.mapping import ValueType


class CmpOp(enum.Enum):
    EQ = "eq"
    NE = "ne"
    LT = "lt"
    LE = "le"
    GT = "gt"
    GE = "ge"

    def mirror(self) -> "CmpOp":
        return _MIRROR.get(self, self)


_MIRROR = {
    CmpOp.LT: CmpOp.GT,
    CmpOp.GT: CmpOp.LT,
    CmpOp.LE: CmpOp.GE,
    CmpOp.GE: CmpOp.LE,
}


class ArithOp(enum.Enum):
    ADD = "add"
    SUB = "sub"
    MULT = "mult"
    DIV = "div"
    INT_DIV = "int_div"
    MOD = "mod"


class Truth(enum.Enum):
    TRUE = "true"
    FALSE = "false"
    UNKNOWN = "unknown"


class Anchor(enum.Enum):
    CONTAINS = "contains"
    STARTS = "starts_with"
    ENDS = "ends_with"


class SubqueryKind(enum.Enum):
    EXISTS = "exists"
    COUNT = "count"
    SCALAR = "scalar"
    #: ``select`` OR-ed over the rows in three-valued logic: FALSE over no row.
    ANY = "any"
    #: How many rows ``select`` is TRUE on, and NULL where it is NULL on any row.
    TALLY = "tally"


class Expr:
    __slots__ = ()


@dataclass(frozen=True)
class Col(Expr):
    qualifier: str
    path: tuple[str, ...]
    explicit_null: bool = False
    type: ValueType = ValueType.DEFAULT
    omitted: bool = False


@dataclass(frozen=True)
class Lit(Expr):
    v: Any


@dataclass(frozen=True)
class BoolConst(Expr):
    v: bool


@dataclass(frozen=True)
class Cmp(Expr):
    op: CmpOp
    l: Expr
    r: Expr


@dataclass(frozen=True)
class Arith(Expr):
    op: ArithOp
    l: Expr
    r: Expr


@dataclass(frozen=True)
class Concat(Expr):
    l: Expr
    r: Expr


@dataclass(frozen=True)
class Logic(Expr):
    is_and: bool
    xs: tuple[Expr, ...]


@dataclass(frozen=True)
class Not(Expr):
    x: Expr


@dataclass(frozen=True)
class IsNull(Expr):
    x: Expr
    negate: bool = False


@dataclass(frozen=True)
class TruthTest(Expr):
    x: Expr
    want: Truth


@dataclass(frozen=True)
class StrMatch(Expr):
    receiver: Expr
    needle: Expr
    anchor: Anchor


@dataclass(frozen=True)
class Regex(Expr):
    x: Expr
    pattern: Expr


@dataclass(frozen=True)
class NotDistinct(Expr):
    l: Expr
    r: Expr


@dataclass(frozen=True)
class InList(Expr):
    x: Expr
    vs: tuple[Expr, ...]


@dataclass(frozen=True)
class Case(Expr):
    whens: tuple[tuple[Expr, Expr], ...]
    else_: Expr | None = None


@dataclass(frozen=True)
class Call(Expr):
    name: str
    args: tuple[Expr, ...]


@dataclass(frozen=True)
class Cast(Expr):
    x: Expr
    to: str
    try_: bool = False


@dataclass(frozen=True)
class TableItem:
    table: str
    alias: str


@dataclass(frozen=True)
class UnnestItem:
    """``unnest(source) WITH ORDINALITY AS alias(v, o)``: ``v`` is the element, ``o`` from 1."""

    source: Expr
    alias: str


FromItem = TableItem | UnnestItem


@dataclass(frozen=True)
class Subquery(Expr):
    kind: SubqueryKind
    from_: tuple[FromItem, ...]
    correlate: Expr | None
    where: Expr | None = None
    select: Expr | None = None


@dataclass(frozen=True)
class Let(Expr):
    """``body``, with each of ``values`` evaluated once.

    ``body`` holds a value itself, the same object, wherever it reads it, and the renderer spells
    each of those as a reference to the one result. So an expression that reads an operand twice
    grows by the operand's size once, however deep the operand nests.
    """

    values: tuple[Expr, ...]
    body: Expr


def repeatable(e: Any, read: Container[int] = ()) -> bool:
    """Whether spelling ``e`` twice cannot compound: it holds nothing that reads an operand of its
    own twice. A CASE, a subquery and a ``Let`` may, and DuckDB evaluates nullif's first operand
    twice. ``read`` holds the identities of values already evaluated once, which cost a name."""
    if id(e) in read:
        return True
    if isinstance(e, (Case, Subquery, Let)):
        return False
    if isinstance(e, Call) and e.name == "nullif":
        return False
    if isinstance(e, Expr):
        return all(repeatable(getattr(e, f.name), read) for f in fields(e))
    if isinstance(e, tuple):
        return all(repeatable(x, read) for x in e)
    return True


def share(values: Expr | tuple[Expr, ...], body: Expr) -> Expr:
    """``body``, which reads each of ``values`` more than once, with each evaluated once."""
    values = values if isinstance(values, tuple) else (values,)
    kept = tuple(v for v in values if not repeatable(v))
    return Let(kept, body) if kept else body


def within(e: Expr, f: Callable[[Expr], Expr]) -> Expr:
    """``f`` applied to the expression ``e`` evaluates to, inside whatever ``e`` shares."""
    return Let(e.values, within(e.body, f)) if isinstance(e, Let) else f(e)


def unshared(e: Expr) -> Expr:
    return unshared(e.body) if isinstance(e, Let) else e


def combine(is_and: bool, xs: list[Expr] | tuple[Expr, ...]) -> Expr:
    if not xs:
        return BoolConst(is_and)
    if len(xs) == 1:
        return xs[0]
    return Logic(is_and, tuple(xs))


def and_(*xs: Expr) -> Expr:
    return combine(True, xs)


def or_(*xs: Expr) -> Expr:
    return combine(False, xs)


def when(
    cond: Expr, then: Expr, *more: tuple[Expr, Expr], else_: Expr | None = None
) -> Case:
    return Case(((cond, then), *more), else_)


def ternary(cond: Expr, then: Expr, els: Expr) -> Expr:
    """``then`` where ``cond`` is TRUE, ``els`` where it is FALSE and NULL where it is NULL."""
    return share(cond, when(cond, then, (Not(cond), els)))
