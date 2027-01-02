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
    Let,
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
    repeatable,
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
_CAST_TYPES = frozenset({"VARCHAR", "DOUBLE", "BIGINT", "HUGEINT", "BOOLEAN"})

# One aggregate over one reading of the predicate decides a subquery that has three outcomes. Each
# row's verdict becomes a number the aggregate ranks, and the total is read once. A CASE would
# spell the predicate once per outcome, and DuckDB evaluates the operand of a simple CASE and of
# nullif once per branch, so a predicate nested in another doubled at every level.

#: TRUE outranks NULL, which outranks FALSE: the greatest verdict is the three-valued OR, and it
#: indexes the answer. No row leaves no verdict, which is FALSE.
_ANY_VERDICT = "coalesce(2 * CAST({} AS TINYINT), 1)"
_ANY = "[FALSE, NULL, TRUE][coalesce({}, 0) + 1]"
#: TRUE counts one and NULL counts 2^63, so the sum leaves BIGINT exactly where a verdict is NULL.
_TALLY_VERDICT = "coalesce(CAST({} AS HUGEINT), 9223372036854775808)"
_TALLY = "TRY_CAST(coalesce({}, 0) AS BIGINT)"
_FOLDS = {
    SubqueryKind.ANY: ("max", _ANY_VERDICT, _ANY),
    SubqueryKind.TALLY: ("sum", _TALLY_VERDICT, _TALLY),
}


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
    if isinstance(e, Let):
        return _is_text(e.body)
    return False


class Renderer:
    def __init__(self) -> None:
        self.params: list[Any] = []
        self.lambdas: set[str] = set()
        #: The lambdas whose body reads the element's position, which DuckDB counts only on request.
        self.positions: set[str] = set()
        #: How to read each value a ``Let`` being rendered evaluated, by the value's identity.
        self.shared: dict[int, str] = {}
        self.names = 0
        #: How many lambdas enclose the expression being rendered: DuckDB takes no subquery there.
        self.depth = 0

    def render(self, e: Expr) -> str:
        read = self.shared.get(id(e))
        if read is not None:
            return read
        method = _RENDER.get(type(e))
        if method is None:
            raise Unsupported(f"cannot render expression of type {type(e).__name__}")
        return method(self, e)

    def col(self, e: Col) -> str:
        if e.qualifier in self.lambdas:
            head = e.qualifier if e.path[0] == "v" else e.qualifier + "_o"
            if e.path[0] != "v":
                self.positions.add(e.qualifier)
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

    def let(self, e: Let) -> str:
        # A value that only reads values already evaluated is as cheap to spell again.
        values = [v for v in e.values if not repeatable(v, self.shared)]
        if not values:
            return self.render(e.body)
        self.names += 1
        name = f"cerbos_let_{self.names}"
        fields_ = [f"v{i}" for i in range(1, len(values) + 1)]
        ids = frozenset(id(v) for v in values)
        if self.depth == 0 and not self.lambda_safe(e.body, ids):
            # The body holds a subquery, which DuckDB takes in no lambda: a derived table names
            # the values instead. Its text follows the body's, and so do its parameters.
            reads = [quote(f"{name}_{f}") for f in fields_]
            body = self.reading(values, reads, e.body)
            columns = ", ".join(
                f"{self.render(v)} AS {r}" for v, r in zip(values, reads)
            )
            return f"(SELECT {body} FROM (SELECT {columns}))"
        # A lambda over a one-element list: its parameter is the value, or a struct of them.
        if len(values) == 1:
            bound = self.render(values[0])
            reads = [quote(name)]
        else:
            pairs = ", ".join(
                f"'{f}': {self.render(v)}" for f, v in zip(fields_, values)
            )
            bound = "{" + pairs + "}"
            reads = [f"{quote(name)}.{quote(f)}" for f in fields_]
        self.depth += 1
        body = self.reading(values, reads, e.body)
        self.depth -= 1
        return f"(list_transform([{bound}], lambda {quote(name)}: {body})[1])"

    def reading(self, values: list[Expr], reads: list[str], body: Expr) -> str:
        self.shared.update(zip(map(id, values), reads))
        out = self.render(body)
        for v in values:
            del self.shared[id(v)]
        return out

    def subquery(self, s: Subquery) -> str:
        if self.lambda_form(s):
            return self.list_filter(s)
        assert self.depth == 0
        fold = _FOLDS.get(s.kind)
        if s.kind == SubqueryKind.EXISTS:
            select = "SELECT 1"
        elif s.kind == SubqueryKind.COUNT:
            select = "SELECT count(*)"
        else:
            assert s.select is not None
            select = self.render(s.select)
            if fold is not None:
                select = f"{fold[0]}({fold[1].format(select)})"
            select = f"SELECT {select}"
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
        if fold is not None:
            return f"({fold[2].format(f'({body})')})"
        return f"(EXISTS ({body}))" if s.kind == SubqueryKind.EXISTS else f"({body})"

    def lambda_(self, alias: str, e: Expr, spell: str = "{}") -> str:
        """A lambda over the elements of a list, and over their positions where ``e`` reads one."""
        self.lambdas.add(alias)
        self.depth += 1
        body = spell.format(self.render(e))
        self.depth -= 1
        self.lambdas.discard(alias)
        parameters = quote(alias)
        if alias in self.positions:
            self.positions.discard(alias)
            parameters += f", {quote(alias + '_o')}"
        return f"lambda {parameters}: {body}"

    def list_filter(self, s: Subquery) -> str:
        item = s.from_[0]
        assert isinstance(item, UnnestItem)
        kept = self.render(item.source)
        if s.correlate is not None or s.where is not None:
            where = and_(*(c for c in (s.correlate, s.where) if c is not None))
            kept = f"list_filter({kept}, {self.lambda_(item.alias, where)})"
        if s.kind == SubqueryKind.EXISTS:
            return f"coalesce(len({kept}) > 0, FALSE)"
        if s.kind == SubqueryKind.COUNT:
            return f"coalesce(len({kept}), 0)"
        assert s.select is not None
        fold = _FOLDS.get(s.kind)
        if fold is None:
            return f"(list_transform({kept}, {self.lambda_(item.alias, s.select)})[1])"
        verdicts = (
            f"list_transform({kept}, {self.lambda_(item.alias, s.select, fold[1])})"
        )
        return f"({fold[2].format(f'list_{fold[0]}({verdicts})')})"

    def lambda_form(self, s: Subquery, read: frozenset[int] = frozenset()) -> bool:
        """A subquery over one list's elements, which DuckDB evaluates in place with a list
        function instead of a correlated join. DuckDB rejects a subquery inside a lambda, so every
        subquery in the predicate must take this form too."""
        return (
            len(s.from_) == 1
            and isinstance(s.from_[0], UnnestItem)
            and self.lambda_safe((s.correlate, s.where, s.select), read)
        )

    def lambda_safe(self, e: Any, read: frozenset[int]) -> bool:
        """Whether every subquery under ``e`` takes the lambda form. ``read`` holds the values a
        ``Let`` on the way down evaluated: what reads one holds no subquery of its own."""
        if e is None or id(e) in read or id(e) in self.shared:
            return True
        if isinstance(e, Subquery):
            return self.lambda_form(e, read) and self.lambda_safe(
                e.from_[0].source, read
            )
        if isinstance(e, Let):
            return self.lambda_safe(e.values, read) and self.lambda_safe(
                e.body, read | {id(v) for v in e.values}
            )
        if isinstance(e, Expr):
            return all(self.lambda_safe(getattr(e, f.name), read) for f in fields(e))
        if isinstance(e, tuple):
            return all(self.lambda_safe(v, read) for v in e)
        return True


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
    Let: Renderer.let,
}
