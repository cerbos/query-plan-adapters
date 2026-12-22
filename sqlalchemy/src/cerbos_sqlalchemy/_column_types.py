# Copyright 2021-2026 Zenauth Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Which column types a mapped attribute may have, and how each is read as the CEL value.

The PDP sees the value the application read from the column and sent. A type whose SQL
comparison can disagree with that value is rewritten here, or refused when it is mapped.
"""

import re
import uuid
from datetime import date
from typing import Any

from sqlalchemy import (
    ARRAY,
    CHAR,
    JSON,
    NCHAR,
    Boolean,
    Date,
    DateTime,
    Enum,
    Float,
    Integer,
    Numeric,
    String,
    TypeDecorator,
    case,
    cast,
    literal,
    true,
)
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.sql import operators
from sqlalchemy.sql.elements import True_, UnaryExpression
from sqlalchemy.sql.expression import ColumnElement
from sqlalchemy.sql.functions import FunctionElement
from sqlalchemy.sql.sqltypes import NullType
from sqlalchemy.types import UserDefinedType

from cerbos_sqlalchemy._nullness import is_not_null
from cerbos_sqlalchemy.errors import UnsupportedPlanError

_SCALAR_TYPES = (String, Integer, Numeric, Boolean, DateTime, JSON, ARRAY, NullType)
_VALUE_HOOKS = (
    "bind_processor",
    "result_processor",
    "literal_processor",
    "process_bind_param",
    "process_result_value",
    "process_literal_param",
    "bind_expression",
    "column_expression",
)
_MYSQL = ("mysql", "mariadb")


def _base_type(type_: Any) -> Any:
    """Unwrap type decorators, including SQLAlchemy 1.4's ``Variant`` from ``with_variant()``."""
    while isinstance(type_, TypeDecorator):
        type_ = type_.impl
    return type_


def is_uuid(value: Any) -> bool:
    """A column whose type is SQLAlchemy's ``Uuid`` or PostgreSQL's ``UUID``."""
    type_ = _base_type(getattr(value, "type", None))
    return getattr(type_, "__visit_name__", "").lower() == "uuid"


def _described(value: Any) -> str:
    """The column as SQL names it, whichever model or alias maps it."""
    return str(getattr(value, "expression", value))


def admit(value: Any) -> Any:
    """Return a mapped column as an expression whose SQL value is what CEL compares, or
    refuse its type. Anything that is not a column expression passes through."""
    if not isinstance(value, (ColumnElement, InstrumentedAttribute)):
        return value
    declared = getattr(value, "type", None)
    type_ = declared
    while isinstance(type_, TypeDecorator):
        if any(
            getattr(type(type_), hook, None) is not getattr(TypeDecorator, hook, None)
            for hook in _VALUE_HOOKS
        ):
            raise UnsupportedPlanError(
                f"{_described(value)} has the type {type(type_).__name__}, which converts values "
                "between the application and the database, so the stored value is not "
                "the one the application sends; map an expression whose SQL value is"
            )
        type_ = type_.impl
    if isinstance(type_, Enum):
        _require_unambiguous_enum(value, type_)
        # The label as text: a native enum refuses a literal outside its labels and
        # orders by declaration.
        return cast(value, String)
    if isinstance(type_, (CHAR, NCHAR)):
        return _PaddedChar(value)
    if isinstance(type_, Float):
        if _declared_single(type_):
            raise UnsupportedPlanError(
                _single_precision_refusal(_described(value), "every store")
            )
        return _DoublePrecision(value)
    if isinstance(type_, Date) and not isinstance(type_, DateTime):
        return _DateText(value)
    if is_uuid(value) or isinstance(type_, _SCALAR_TYPES):
        return value
    raise UnsupportedPlanError(
        f"{_described(value)} has the column type {type(type_).__name__}, which the adapter does "
        "not translate: its SQL comparisons are not known to agree with the value the "
        "application sends; map an expression of a supported type"
    )


def _require_unambiguous_enum(value: Any, type_: Enum) -> None:
    enum_class = getattr(type_, "enum_class", None)
    if enum_class is None:
        return
    if any(member.name != member.value for member in enum_class):
        raise UnsupportedPlanError(
            f"{_described(value)} maps {enum_class.__name__}, whose member names and values differ, "
            "so the label the column stores need not be what the application sends; map "
            "cast(column, String) if it sends the stored label"
        )


# -- UUID ------------------------------------------------------------------------------------


def uuid_literal(column: Any, value: Any) -> Any:
    """``value`` bound against a UUID column, or None if CEL's string equality can never
    hold: only the lower-case hyphenated spelling the application reads back matches."""
    if not isinstance(value, str):
        return None
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        return None
    if str(parsed) != value:
        return None
    type_ = _base_type(column.type)
    return literal(parsed if getattr(type_, "as_uuid", True) else value, column.type)


def compare_uuid(operator: str, left: Any, right: Any) -> Any:
    """``==``/``!=`` with a UUID column on one side, else a refusal."""
    column, other = (left, right) if is_uuid(left) else (right, left)
    if other is None:
        return column == None if operator == "eq" else column != None
    if operator not in ("eq", "ne"):
        raise UnsupportedPlanError(
            f"`{operator}` on a UUID column has no translation: only == and != "
            "compare it with the string the application sends"
        )
    if isinstance(other, (ColumnElement, InstrumentedAttribute)):
        require_comparable(column, other)
        return column == other if operator == "eq" else column != other
    bound = uuid_literal(column, other)
    if bound is None:
        return case((is_not_null(column), literal(operator == "ne")))
    return column == bound if operator == "eq" else column != bound


def uuid_members(column: Any, members: list[Any]) -> list[Any]:
    """The members of a literal list that a UUID column can equal, bound as UUIDs."""
    bound = [uuid_literal(column, member) for member in members]
    return [member for member in bound if member is not None]


def require_comparable(left: Any, right: Any) -> None:
    """Refuse comparing a UUID column with anything but another UUID column: the other
    side's SQL value need not spell the UUID as the application reads it back."""
    if is_uuid(left) != is_uuid(right):
        raise UnsupportedPlanError(
            "a UUID column compared with an expression of another type has no "
            "translation: their SQL values need not spell the UUID the same way"
        )


# -- text views ------------------------------------------------------------------------------


class _PaddedChar(FunctionElement):
    """A fixed-width ``CHAR(n)`` as the application reads it.

    PostgreSQL returns the value padded to ``n`` but compares it with trailing spaces
    ignored, so ``code = 'ab'`` holds for ``'ab   '``. SQLite does not pad, and MySQL
    strips the padding on read and in comparisons.
    """

    name = "cerbos_padded_char"
    type = String()
    inherit_cache = True


@compiles(_PaddedChar)
def _padded_char(element, compiler, **kw):
    return compiler.process(element.clauses, **kw)


@compiles(_PaddedChar, "postgresql")
def _padded_char_postgresql(element, compiler, **kw):
    (column,) = element.clauses.clauses
    width = getattr(_base_type(column.type), "length", None) or 1
    return f"rpad(CAST({compiler.process(column, **kw)} AS TEXT), {int(width)})"


class _DateText(FunctionElement):
    """A ``DATE`` as the ISO 8601 string the application sends for it.

    Compared as a date, ``day = '2024-1-5'`` holds on PostgreSQL and MySQL, but no
    application reads that spelling back.
    """

    name = "cerbos_date_text"
    type = String()
    inherit_cache = True


@compiles(_DateText)
def _date_text(element, compiler, **kw):
    if compiler.dialect.name != "default":
        raise UnsupportedPlanError(
            f"a DATE column is read as text on SQLite, PostgreSQL and MySQL only, not "
            f"{compiler.dialect.name}"
        )
    return f"CAST({compiler.process(element.clauses, **kw)} AS VARCHAR)"


@compiles(_DateText, "sqlite")
def _date_text_sqlite(element, compiler, **kw):
    # SQLAlchemy stores a Date on SQLite as its ISO text.
    return compiler.process(element.clauses, **kw)


@compiles(_DateText, "postgresql")
def _date_text_postgresql(element, compiler, **kw):
    # Not CAST: DateStyle can change it.
    return f"to_char({compiler.process(element.clauses, **kw)}, 'YYYY-MM-DD')"


@compiles(_DateText, "mysql")
@compiles(_DateText, "mariadb")
def _date_text_mysql(element, compiler, **kw):
    return f"CAST({compiler.process(element.clauses, **kw)} AS CHAR)"


class _DoublePrecision(FunctionElement):
    """A float column, refused where the store keeps it in single precision.

    A single-precision ``0.1`` is ``0.100000001490116`` in SQL, so ``score > 0.1`` holds,
    while the driver reads it back as ``0.1``. Which declaration is single precision
    depends on the store: ``Float()`` is ``FLOAT``, single on MySQL and double elsewhere.
    """

    name = "cerbos_double_precision"
    type = Float(precision=53)
    inherit_cache = True


def _declared_single(type_: Float) -> bool:
    """A float declared single precision on every store but SQLite, which stores a double:
    ``Float(p)`` with ``p <= 24``, or MySQL's ``FLOAT``. Others depend on the store."""
    precision = getattr(type_, "precision", None)
    if precision is not None and precision <= 24:
        return True
    return type(type_).__module__.startswith("sqlalchemy.dialects.mysql") and (
        type_.__visit_name__ == "FLOAT"
        and (precision is None or getattr(type_, "scale", None) is not None)
    )


def _single_precision_refusal(column: str, where: str) -> str:
    return (
        f"{column} is a single-precision float on {where}: SQL compares the stored "
        "binary value, but the driver reads back its shortest decimal, so comparisons "
        "with a literal disagree; use a double-precision column"
    )


_FLOAT = re.compile(r"FLOAT(?:\((\d+)\s*(,[^)]*)?\))?")


def _single_precision(type_: Any, dialect: Any) -> bool:
    """Whether the column SQLAlchemy creates for ``type_`` is single precision. Its DDL
    decides: ``REAL`` is created as ``FLOAT``, a double on PostgreSQL."""
    if dialect.name == "sqlite":
        return False
    compiler = getattr(dialect, "type_compiler_instance", None) or dialect.type_compiler
    rendered = compiler.process(type_.dialect_impl(dialect)).upper()
    if rendered.startswith("REAL"):
        # MySQL's REAL is DOUBLE unless REAL_AS_FLOAT is set.
        return dialect.name not in _MYSQL
    match = _FLOAT.match(rendered)
    if match is None:
        return False
    precision, scale = match.groups()
    if precision is None:
        return dialect.name in _MYSQL
    return scale is not None or int(precision) <= 24


@compiles(_DoublePrecision)
def _double_precision(element, compiler, **kw):
    (column,) = element.clauses.clauses
    if compiler.dialect.name != "default" and _single_precision(
        column.type, compiler.dialect
    ):
        raise UnsupportedPlanError(
            _single_precision_refusal(_described(column), compiler.dialect.name)
        )
    return compiler.process(column, **kw)


# -- indexable prefilters ---------------------------------------------------------------------


class _Bpchar(UserDefinedType):
    cache_ok = True

    def get_col_spec(self, **kw):
        return "BPCHAR"


class _Prefiltered(FunctionElement):
    """``exact``, a test of a text view against string literals, after the same test on the
    column itself in the store's own type, which every row ``exact`` keeps also passes. The
    pair has ``exact``'s three-valued result, and an index on the column serves the prefilter,
    where the text view reads every row."""

    name = "cerbos_prefiltered"
    type = Boolean()
    inherit_cache = True
    _is_implicitly_boolean = True

    # A predicate already: not `(...) = 1` on MySQL, where no index serves that.
    def self_group(self, against=None):
        return self

    def _negate(self):
        return UnaryExpression(self, operator=operators.inv)


@compiles(_Prefiltered)
def _prefiltered(element, compiler, **kw):
    postgresql, mysql, exact = element.clauses.clauses
    prefilter = {"postgresql": postgresql, "mysql": mysql}.get(compiler.dialect.name)
    if prefilter is None or isinstance(prefilter, True_):
        return f"({compiler.process(exact, **kw)})"
    return f"({compiler.process(prefilter, **kw)} AND {compiler.process(exact, **kw)})"


_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


def _iso_date(value: str) -> bool:
    if _ISO_DATE.fullmatch(value) is None:
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def prefiltered(view: Any, values: list[Any], exact: Any) -> Any:
    """``exact`` with an indexable prefilter when ``view`` is a text view of a ``CHAR(n)`` or
    ``DATE`` column and every literal can be read back in the column's own type; else ``exact``."""
    if not values or not all(isinstance(value, str) for value in values):
        return exact
    if isinstance(view, _PaddedChar):
        (column,) = view.clauses.clauses
        width = getattr(_base_type(column.type), "length", None) or 1
        # rpad() returns exactly `width` characters, so no other literal can equal it; bpchar
        # equality ignores trailing spaces, as `rpad(CAST(col AS TEXT), n)` reads them.
        members = [value for value in values if len(value) == width]
        if not members:
            return exact
        postgresql = column.in_(
            [cast(literal(v, String()), _Bpchar()) for v in members]
        )
        return _Prefiltered(postgresql, true(), exact)
    if isinstance(view, _DateText):
        # to_char() also prints a BC date and a date past 9999 in this shape, and infinity as
        # ''. Only canonical AD dates can be read back, so any other literal drops the
        # prefilter; a BC date spells the same.
        if not all(_iso_date(value) for value in values):
            return exact
        (column,) = view.clauses.clauses
        postgresql = column.in_(
            [
                cast(literal(v, String()), Date())
                for value in values
                for v in (value, f"{value} BC")
            ]
        )
        mysql = column.in_([cast(literal(v, String()), Date()) for v in values])
        return _Prefiltered(postgresql, mysql, exact)
    return exact
