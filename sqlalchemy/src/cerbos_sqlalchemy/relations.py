# Copyright 2021-2027 Zenauth Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Collection macros over a related table, as ``operator_override_fns``.

See "Collections in a related table" and "Mapping hazards" in the README.
"""

from collections.abc import Callable, Sequence
from typing import Any

from sqlalchemy import (
    and_,
    case,
    exists,
    false,
    func,
    literal,
    not_,
    null,
    or_,
    select,
    true,
)

from cerbos_sqlalchemy._column_types import admit, require_comparable
from cerbos_sqlalchemy._nullness import is_null, never_null
from cerbos_sqlalchemy._operators import OPERATOR_FNS, exact_pair, require_lowerable
from cerbos_sqlalchemy._truth import (
    ThreeValued,
    constant,
    holds_macro,
    leaves,
    negate,
    reads_three_valued,
    side,
)
from cerbos_sqlalchemy.errors import UnsupportedPlanError

__all__ = ["Relation", "relation_overrides", "require_hops"]


def require_hops(
    expression: Any,
    hop_correlation: Sequence[Any],
    correlate: Sequence[Any] = (),
) -> Any:
    """Make ``expression`` UNKNOWN unless every intermediate to-one hop exists.

    CEL denies when an intermediate parent in ``a.b.c`` is absent, but a subquery
    cannot tell an absent parent from a childless one, so ``all``, ``!exists`` and
    a zero count would admit rows the PDP denies. The ``CASE`` has no ``ELSE``: a
    missing hop yields NULL, which stays excluded under negation too. Route every
    operator that reads a chain through this, not just the macros, because a bare
    ``EXISTS`` is two-valued. See #309, #315 and #316.

    Args:
        expression: The answer the chain produces, e.g. an ``EXISTS``, a scalar
            count subquery, or a ``CASE`` over either.
        hop_correlation: Join predicates for the intermediate hops only, not the
            element table. If empty, ``expression`` is returned unchanged so a
            direct collection keeps its empty-collection semantics.
        correlate: Entities the guard subquery must correlate against. SQLAlchemy
            auto-correlates only with the immediately enclosing SELECT, so an
            outer entity referenced from a nested subquery would otherwise become
            a cartesian product.

    Returns:
        ``expression`` wrapped in a ``CASE`` that is NULL when a hop is missing.
    """
    return _hop_guard(
        expression, hop_correlation, lambda guard: guard.correlate(*correlate)
    )


def _hop_guard(
    expression: Any,
    hop_correlation: Sequence[Any],
    correlated: Callable[[Any], Any],
) -> Any:
    if not hop_correlation:
        return expression
    return case((_hops_exist(hop_correlation, correlated), expression))


def _hops_exist(
    hop_correlation: Sequence[Any], correlated: Callable[[Any], Any]
) -> Any:
    guard = select(literal(1))
    for predicate in hop_correlation:
        guard = guard.where(predicate)
    return exists(correlated(guard))


class Relation:
    """A collection attribute held in a related table, as an ``attr_map`` value.

    Map the collection attribute to a ``Relation`` and each lambda variable that
    ranges over it to the element table's columns.

    Args:
        correlation: Predicates joining an element row to the row that owns the
            collection, through every intermediate hop.
        correlate: Entities the subqueries correlate against: the queried table,
            and every enclosing lambda's table for a nested collection.
            SQLAlchemy auto-correlates only with the immediately enclosing SELECT.
        member: The element column compared by ``in`` and ``hasIntersection``
            when the collection is a list of scalars.
        hop_correlation: The predicates of ``correlation`` that cross an
            intermediate to-one hop (``a`` in ``a.b``), passed to ``require_hops``.
    """

    def __init__(
        self,
        correlation: Sequence[Any],
        correlate: Sequence[Any] = (),
        *,
        member: Any = None,
        hop_correlation: Sequence[Any] = (),
    ) -> None:
        self.correlation = tuple(correlation)
        self.correlate = tuple(correlate)
        self.member = member
        self.hop_correlation = tuple(hop_correlation)
        self._target: Any = None
        self._correlated: Callable[[Any], Any] = lambda query: query.correlate(
            *self.correlate
        )
        self._hops_correlated = self._correlated

    @classmethod
    def _inferred(
        cls,
        correlation: Sequence[Any],
        *,
        member: Any,
        hop_correlation: Sequence[Any],
        own: Sequence[Any],
        hop_own: Sequence[Any],
        target: Any,
    ) -> "Relation":
        relation = cls(correlation, member=member, hop_correlation=hop_correlation)
        relation._target = target
        relation._correlated = lambda query: query.correlate_except(*own)
        relation._hops_correlated = lambda query: query.correlate_except(*hop_own)
        return relation

    def __repr__(self) -> str:
        return f"Relation({', '.join(str(p) for p in self.correlation)})"

    def _exists(self, *conditions: Any) -> Any:
        query = select(literal(1))
        for predicate in (*self.correlation, *conditions):
            query = query.where(predicate)
        return exists(self._correlated(query))

    def _count(self, *conditions: Any) -> Any:
        query = select(func.count())
        for predicate in (*self.correlation, *conditions):
            query = query.where(predicate)
        return self._correlated(query).scalar_subquery()

    def _guarded(self, expression: Any) -> Any:
        return _hop_guard(expression, self.hop_correlation, self._hops_correlated)

    def _decided(self, condition: Any) -> Any:
        """``_guarded`` for a condition, which an enclosing macro reads one side at a time."""
        if not self.hop_correlation:
            return condition
        if not (isinstance(condition, ThreeValued) or never_null(condition)):
            return self._guarded(condition)
        hops = _hops_exist(self.hop_correlation, self._hops_correlated)
        return ThreeValued(
            and_(hops, side(condition, True, exact=True)),
            and_(hops, side(condition, False, exact=True)),
            (hops, condition),
        )

    def _errors(self, body: Any) -> Any:
        return self._exists(is_null(body))

    def _each(self, **columns: Any) -> Any:
        """A derived table of one row per element, holding each of ``columns`` evaluated
        once. A body that holds a macro would otherwise be written once for every truth
        value asked of it, and double the SQL at every level of nesting."""
        query = select(*(value.label(name) for name, value in columns.items()))
        for predicate in self.correlation:
            query = query.where(predicate)
        return self._correlated(query).subquery()

    def _tally(self, body: Any, *conditions: Any) -> Any:
        """How many elements hold ``body`` and ``conditions``, or NULL if any element's
        ``body`` is NULL."""
        if never_null(body) or not holds_macro(body):
            return case(
                (self._errors(body), null()), else_=self._count(body, *conditions)
            )
        each = self._each(body=body, counted=and_(true(), *conditions))
        return select(
            case(
                (_some_unknown(each.c.body), null()),
                else_=func.count(case((and_(each.c.body, each.c.counted), 1))),
            )
        ).scalar_subquery()

    def _verdict(self, body: Any, decisive: bool) -> Any:
        """``exists`` or ``all`` (see ``_quantifier``) over a body evaluated once."""
        held = self._each(body=body).c.body
        decided = func.count(case((held if decisive else not_(held), 1))) > 0
        return select(
            case(
                (decided, constant(decisive)),
                (_some_unknown(held), null()),
                else_=constant(not decisive),
            )
        ).scalar_subquery()


def _some_unknown(held: Any) -> Any:
    """Inside an aggregate query: whether ``held`` is NULL on any row."""
    return func.count() != func.count(held)


class _Deferred:
    def __init__(self, kind: str, relation: Relation, body: Any) -> None:
        self.kind = kind
        self.relation = relation
        self.body = body

    def __repr__(self) -> str:
        return f"{self.kind}({self.relation!r})"


def _relation(operator: str, operand: Any) -> Relation:
    if not isinstance(operand, Relation):
        raise UnsupportedPlanError(
            f"{operator} is translated by relation_overrides() only over an attribute "
            f"mapped to a Relation, not {operand!r}"
        )
    return operand


def _default(operator: str, left: Any, right: Any) -> Any:
    require_lowerable(operator, left)
    require_lowerable(operator, right)
    return OPERATOR_FNS[operator](left, right)


def _quantifier(operator: str, decisive: bool) -> Callable[[Any, Any], Any]:
    """``exists`` (``decisive`` True) or ``all`` (False): one element whose body is
    ``decisive`` decides the macro, else one whose body is NULL makes it NULL."""

    def apply(collection: Any, body: Any) -> Any:
        relation = _relation(operator, collection)
        decided = relation._exists(side(body, decisive))
        if never_null(body):
            return relation._decided(decided if decisive else not_(decided))
        if any(holds_macro(leaf) and not never_null(leaf) for leaf in leaves(body)):
            # `side` cannot split such a condition, so each side would hold it whole.
            return relation._decided(relation._verdict(body, decisive))
        # An element not known to be the other value: with none decisive, a NULL one.
        open_ = relation._exists(negate(side(body, not decisive, exact=True)))
        sides = (decided, negate(open_))
        return relation._decided(
            ThreeValued(
                *(sides if decisive else reversed(sides)),
                (decided, constant(decisive)),
                (open_ if reads_three_valued(body) else relation._errors(body), null()),
                else_=constant(not decisive),
            )
        )

    return apply


def _exists_one_fn(collection: Any, body: Any) -> Any:
    relation = _relation("exists_one", collection)
    one = relation._count(body) == 1
    if never_null(body):
        return relation._decided(one)
    if holds_macro(body):
        return relation._decided(relation._tally(body) == 1)
    return relation._decided(case((relation._errors(body), null()), else_=one))


def _filter_fn(collection: Any, body: Any) -> _Deferred:
    return _Deferred("filter", _relation("filter", collection), body)


def _map_fn(collection: Any, projected: Any) -> _Deferred:
    return _Deferred("map", _relation("map", collection), projected)


def _size_fn(target: Any, _: Any) -> Any:
    if isinstance(target, Relation):
        return target._guarded(target._count())
    if isinstance(target, _Deferred) and target.kind == "filter":
        relation, body = target.relation, target.body
        return relation._guarded(relation._tally(body))
    if isinstance(target, _Deferred):
        raise UnsupportedPlanError(f"size over {target!r} is not translated")
    require_lowerable("size", target)
    return OPERATOR_FNS["size"](target, None)


def _members(relation: Relation, operator: str) -> Any:
    if relation.member is None:
        raise UnsupportedPlanError(
            f"{operator} over {relation!r} needs the Relation's member column"
        )
    return admit(relation.member)


def _has_intersection_fn(left: Any, right: Any) -> Any:
    mapped, values = (right, left) if isinstance(left, list) else (left, right)
    if not isinstance(values, list):
        raise UnsupportedPlanError(
            "hasIntersection is translated only against a literal list"
        )
    if isinstance(mapped, Relation):
        if not values:
            return mapped._decided(false())
        member = _members(mapped, "hasIntersection")
        return mapped._decided(mapped._exists(OPERATOR_FNS["in"](member, values)))
    if isinstance(mapped, _Deferred) and mapped.kind == "map":
        relation, projected = mapped.relation, mapped.body
        if not values:
            return relation._decided(
                case((relation._errors(projected), null()), else_=false())
            )
        return relation._decided(
            case(
                (relation._errors(projected), null()),
                (relation._exists(OPERATOR_FNS["in"](projected, values)), true()),
                else_=false(),
            )
        )
    raise UnsupportedPlanError(
        "hasIntersection is translated only over a Relation or its map() projection"
    )


def _is_subset_fn(collection: Any, values: Any) -> Any:
    """``collection.isSubset([...])``: no element lies outside the literal list.

    A relation's NULL member is a null element, which only a null literal holds. A
    ``map()`` projection that is NULL is an error, which denies the whole list.
    """
    if not isinstance(values, list):
        raise UnsupportedPlanError("isSubset is translated only against a literal list")
    if isinstance(collection, Relation):
        relation, element = collection, _members(collection, "isSubset")
    elif isinstance(collection, _Deferred) and collection.kind == "map":
        relation, element = collection.relation, collection.body
    else:
        raise UnsupportedPlanError(
            "isSubset is translated only over a Relation or its map() projection"
        )
    inside = OPERATOR_FNS["in"](element, values)
    outside = not_(inside) if None in values else or_(is_null(element), not_(inside))
    subset = not_(relation._exists(outside))
    if relation is not collection:
        subset = case((relation._errors(element), null()), else_=subset)
    return relation._decided(subset)


def _relation_membership(relation: Relation, value: Any) -> Any:
    if isinstance(value, (list, dict)):
        raise UnsupportedPlanError(
            "Membership with a structured element has no scalar SQL lowering"
        )
    member = _members(relation, "in")
    if value is None:
        predicate = is_null(member)
    elif hasattr(value, "is_"):
        require_comparable(member, value)
        left, right = exact_pair(member, value)
        predicate = or_(left == right, and_(is_null(member), is_null(value)))
    else:
        predicate = OPERATOR_FNS["in"](member, [value])
    return relation._decided(relation._exists(predicate))


def _deferred_membership(needle: Any, deferred: _Deferred) -> Any:
    if needle is None or not isinstance(needle, (str, int, float, bool)):
        raise UnsupportedPlanError(
            f"in over {deferred.kind}() is lowered for a scalar literal needle only"
        )
    if deferred.kind == "map":
        return _has_intersection_fn(deferred, [needle])
    relation, body = deferred.relation, deferred.body
    found = OPERATOR_FNS["in"](_members(relation, "in"), [needle])
    if holds_macro(body) and not never_null(body):
        return relation._decided(relation._tally(body, found) > 0)
    return relation._decided(
        case(
            (relation._errors(body), null()),
            (relation._exists(body, found), true()),
            else_=false(),
        )
    )


def _in_fn(needle: Any, haystack: Any) -> Any:
    if isinstance(haystack, _Deferred):
        return _deferred_membership(needle, haystack)
    if isinstance(needle, Relation):
        return _relation_membership(needle, haystack)
    if isinstance(haystack, Relation):
        return _relation_membership(haystack, needle)
    return _default("in", needle, haystack)


def relation_overrides() -> dict[str, Callable[[Any, Any], Any]]:
    """The ``operator_override_fns`` that translate macros over a ``Relation``.

    ``exists``, ``all``, ``exists_one``, ``size``, ``in``, ``hasIntersection``,
    ``isSubset``, ``size(filter(...))``, ``x in filter(...)``, ``x in map(...)`` and
    ``hasIntersection(map(...), [...])`` are three-valued: a body that is SQL NULL
    is a CEL error, which ``exists`` absorbs only beside a true element and ``all``
    only beside a false one. Every answer goes through ``require_hops``. ``in``,
    ``size`` and ``hasIntersection`` over anything else fall back to the default
    handler.

    Returns:
        A new dict, so it can be merged with other overrides.
    """
    return {
        "lambda": lambda body, _variable: body,
        "exists": _quantifier("exists", True),
        "all": _quantifier("all", False),
        "exists_one": _exists_one_fn,
        "filter": _filter_fn,
        "map": _map_fn,
        "size": _size_fn,
        "hasIntersection": _has_intersection_fn,
        "isSubset": _is_subset_fn,
        "in": _in_fn,
    }
