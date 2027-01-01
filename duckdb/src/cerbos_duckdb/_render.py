# Copyright 2021-2026 Zenauth Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Spells the expression tree as DuckDB SQL with ``?`` placeholders."""

from collections.abc import Callable
from dataclasses import fields
from typing import Any

from cerbos_duckdb._expr import (
    Arith,
    ArithOp,
    BoolConst,
    Call,
    Case,
    Cast,
    Cmp,
    CmpOp,
    Col,
    Concat,
    Expr,
    InList,
    IsNull,
    Lit,
    Logic,
    Not,
    NotDistinct,
    Regex,
    StrMatch,
    Subquery,
    SubqueryKind,
    TableItem,
    Truth,
    TruthTest,
    UnnestItem,
    and_,
)
from cerbos_duckdb._values import Instant, on_microsecond_grid
from cerbos_duckdb.errors import UnsupportedPlanError as Unsupported
from cerbos_duckdb.mapping import ValueType

_CMP = {
    CmpOp.EQ: "=",
    CmpOp.NE: "<>",
    CmpOp.LT: "<",
    CmpOp.LE: "<=",
    CmpOp.GT: ">",
    CmpOp.GE: ">=",
}
_ARITH = {
    ArithOp.ADD: "+",
    ArithOp.SUB: "-",
    ArithOp.MULT: "*",
    ArithOp.DIV: "/",
    ArithOp.INT_DIV: "//",
    ArithOp.MOD: "%",
}
_TRUTH = {Truth.TRUE: "IS TRUE", Truth.FALSE: "IS FALSE", Truth.UNKNOWN: "IS NULL"}
_FUNCTIONS = frozenset(
    {"len", "length", "nullif", "regexp_full_match", "translate", "trunc"}
)
_CAST_TYPES = frozenset({"VARCHAR", "DOUBLE", "BIGINT", "HUGEINT"})


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _is_text(e: Expr) -> bool:
    if isinstance(e, Lit):
        return isinstance(e.v, str)
    if isinstance(e, Col):
        return e.type == ValueType.STRING
    if isinstance(e, Concat):
        return True
    if isinstance(e, Cast):
        return e.to == "VARCHAR"
    if isinstance(e, Call):
        return e.name == "translate"
    if isinstance(e, Subquery):
        return (
            e.kind == SubqueryKind.SCALAR
            and e.select is not None
            and _is_text(e.select)
        )
    return False


class Renderer:
    def __init__(self) -> None:
        self.params: list[Any] = []
        self.lambdas: set[str] = set()

    def render(self, e: Expr) -> str:
        method = _RENDER.get(type(e))
        if method is None:
            raise Unsupported(f"cannot render expression of type {type(e).__name__}")
        return method(self, e)

    def col(self, e: Col) -> str:
        if e.qualifier in self.lambdas:
            head = e.qualifier if e.path[0] == "v" else e.qualifier + "_o"
            col = ".".join(quote(p) for p in (head, *e.path[1:]))
        else:
            col = ".".join(quote(p) for p in (e.qualifier, *e.path))
        # Instants compare as epoch microseconds: a TIMESTAMP column then reads as UTC, not in
        # the session's TimeZone, and a DATE column as its midnight UTC.
        return f"epoch_us({col})" if e.type == ValueType.TIMESTAMP else col

    def cmp(self, e: Cmp) -> str:
        e = on_microsecond_grid(e)
        l, r = self.collated_pair(e.l, e.r)
        return f"({l} {_CMP[e.op]} {r})"

    def logic(self, e: Logic) -> str:
        sep = " AND " if e.is_and else " OR "
        return "(" + sep.join(self.render(x) for x in e.xs) + ")"

    def str_match(self, e: StrMatch) -> str:
        receiver, needle = self.collated_pair(e.receiver, e.needle)
        return f"{e.anchor.value}({receiver}, {needle})"

    def not_distinct(self, e: NotDistinct) -> str:
        l, r = self.collated_pair(e.l, e.r)
        return f"({l} IS NOT DISTINCT FROM {r})"

    def in_list(self, e: InList) -> str:
        text = any(_is_text(v) for v in e.vs) or _is_text(e.x)
        x = self.collated(e.x) if text else self.render(e.x)
        return f"({x} IN ({', '.join(self.render(v) for v in e.vs)}))"

    def case(self, e: Case) -> str:
        parts = ["CASE"]
        for cond, then in e.whens:
            parts.append(f"WHEN {self.render(cond)} THEN {self.render(then)}")
        if e.else_ is not None:
            parts.append(f"ELSE {self.render(e.else_)}")
        return "(" + " ".join(parts) + " END)"

    def call(self, e: Call) -> str:
        if e.name not in _FUNCTIONS:
            raise Unsupported(f'cannot render function "{e.name}"')
        return f"{e.name}({', '.join(self.render(a) for a in e.args)})"

    def cast(self, e: Cast) -> str:
        if e.to not in _CAST_TYPES:
            raise Unsupported(f'cannot render cast to "{e.to}"')
        return f"{'TRY_CAST' if e.try_ else 'CAST'}({self.render(e.x)} AS {e.to})"

    def bind(self, v: Any) -> str:
        if v is None:
            return "NULL"
        if isinstance(v, bool):
            return "TRUE" if v else "FALSE"
        if isinstance(v, Instant):
            self.params.append(v.ns // 1000)
            return "CAST(? AS BIGINT)"
        if isinstance(v, str):
            cast = "VARCHAR"
        elif isinstance(v, float):
            cast = "DOUBLE"
        elif isinstance(v, int):
            cast = "BIGINT"
        else:
            raise Unsupported(f"cannot bind a {type(v).__name__} parameter")
        self.params.append(v)
        return f"CAST(? AS {cast})"

    def collated(self, e: Expr) -> str:
        # The cast lets ENUM, UUID and JSON columns declared as strings take a collation.
        text = (
            self.render(e)
            if isinstance(e, Lit)
            else f"CAST({self.render(e)} AS VARCHAR)"
        )
        return f'({text} COLLATE "binary")'

    def collated_pair(self, l: Expr, r: Expr) -> tuple[str, str]:
        lt, rt = _is_text(l), _is_text(r)
        return (
            self.collated(l) if lt else self.render(l),
            self.collated(r) if rt else self.render(r),
        )

    def subquery(self, s: Subquery) -> str:
        if _lambda_form(s):
            return self.list_filter(s)
        if s.kind == SubqueryKind.EXISTS:
            select = "SELECT 1"
        elif s.kind == SubqueryKind.COUNT:
            select = "SELECT count(*)"
        else:
            assert s.select is not None
            select = f"SELECT {self.render(s.select)}"
        items = []
        for item in s.from_:
            if isinstance(item, TableItem):
                items.append(f"{quote(item.table)} AS {quote(item.alias)}")
            elif isinstance(item, UnnestItem):
                items.append(
                    f'unnest({self.render(item.source)}) WITH ORDINALITY AS {quote(item.alias)}("v", "o")'
                )
        conds = [self.render(c) for c in (s.correlate, s.where) if c is not None]
        where = f" WHERE {' AND '.join(conds)}" if conds else ""
        body = f"{select} FROM {', '.join(items)}{where}"
        return f"(EXISTS ({body}))" if s.kind == SubqueryKind.EXISTS else f"({body})"

    def list_filter(self, s: Subquery) -> str:
        item = s.from_[0]
        assert isinstance(item, UnnestItem)
        source = self.render(item.source)
        where = and_(*(c for c in (s.correlate, s.where) if c is not None))
        if s.correlate is None and s.where is None:
            kept = source
        else:
            self.lambdas.add(item.alias)
            body = self.render(where)
            self.lambdas.discard(item.alias)
            kept = f"list_filter({source}, lambda {quote(item.alias)}, {quote(item.alias + '_o')}: {body})"
        if s.kind == SubqueryKind.EXISTS:
            return f"coalesce(len({kept}) > 0, FALSE)"
        if s.kind == SubqueryKind.COUNT:
            return f"coalesce(len({kept}), 0)"
        assert s.select is not None
        self.lambdas.add(item.alias)
        select = self.render(s.select)
        self.lambdas.discard(item.alias)
        return f"(list_transform({kept}, lambda {quote(item.alias)}, {quote(item.alias + '_o')}: {select})[1])"


_RENDER: dict[type, Callable[[Renderer, Any], str]] = {
    Col: Renderer.col,
    Lit: lambda r, e: r.bind(e.v),
    BoolConst: lambda r, e: "TRUE" if e.v else "FALSE",
    Cmp: Renderer.cmp,
    Arith: lambda r, e: f"({r.render(e.l)} {_ARITH[e.op]} {r.render(e.r)})",
    Concat: lambda r, e: f"({r.render(e.l)} || {r.render(e.r)})",
    Logic: Renderer.logic,
    Not: lambda r, e: f"(NOT {r.render(e.x)})",
    IsNull: lambda r, e: (
        f"({r.render(e.x)} {'IS NOT NULL' if e.negate else 'IS NULL'})"
    ),
    TruthTest: lambda r, e: f"({r.render(e.x)} {_TRUTH[e.want]})",
    StrMatch: Renderer.str_match,
    Regex: lambda r, e: f"regexp_matches({r.collated(e.x)}, {r.render(e.pattern)})",
    NotDistinct: Renderer.not_distinct,
    InList: Renderer.in_list,
    Case: Renderer.case,
    Call: Renderer.call,
    Cast: Renderer.cast,
    Subquery: Renderer.subquery,
}


def _lambda_form(s: Subquery) -> bool:
    """A subquery over one list's elements, which DuckDB evaluates in place with ``list_filter``
    instead of a correlated join. DuckDB rejects a subquery inside a lambda, so every subquery in
    the predicate must take this form too."""
    return (
        len(s.from_) == 1
        and isinstance(s.from_[0], UnnestItem)
        and _lambda_safe((s.correlate, s.where, s.select))
    )


def _lambda_safe(e: Any) -> bool:
    return all(
        _lambda_form(x) and _lambda_safe(x.from_[0].source) for x in _subqueries(e)
    )


def _subqueries(e: Any) -> list[Subquery]:
    if e is None:
        return []
    if isinstance(e, Subquery):
        return [e]
    if isinstance(e, Expr):
        out: list[Subquery] = []
        for f in fields(e):
            out.extend(_subqueries(getattr(e, f.name)))
        return out
    if isinstance(e, tuple):
        return [x for v in e for x in _subqueries(v)]
    return []
