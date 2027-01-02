# Copyright 2021-2027 Zenauth Ltd.
# SPDX-License-Identifier: Apache-2.0

"""The plan's condition tree, decoded from either SDK's wire format into three node types."""

from dataclasses import dataclass
from typing import Any

from cerbos_sqlalchemy.errors import UnsupportedPlanError

_INT64_MAX = 2**63 - 1
_INT64_MIN = -(2**63)

#: Operators whose second operand is a lambda that binds an iteration variable.
LAMBDA_BINDING_OPERATORS = frozenset(
    {"exists", "exists_one", "all", "filter", "map", "except"}
)

#: Operators whose collection operand is read from its declared storage, not ``attr_map``.
COLLECTION_STORAGE_OPERATORS = frozenset({"size", "index"})


@dataclass(frozen=True)
class Value:
    value: Any


@dataclass(frozen=True)
class Variable:
    name: str


@dataclass(frozen=True)
class Expr:
    operator: str
    operands: tuple["Operand", ...]


Operand = Value | Variable | Expr


def lambda_binding(operand: Expr) -> tuple[Operand, Operand, Variable] | None:
    children = operand.operands
    if operand.operator not in LAMBDA_BINDING_OPERATORS or len(children) != 2:
        return None
    collection, lambda_operand = children
    if (
        not isinstance(lambda_operand, Expr)
        or lambda_operand.operator != "lambda"
        or len(lambda_operand.operands) != 2
        or not isinstance(lambda_operand.operands[1], Variable)
    ):
        return None
    body, variable = lambda_operand.operands
    return collection, body, variable


def _widen_integral_literals(node: Any) -> Any:
    """Rebind wire integers that do not fit int64 as floats.

    Plan numbers are doubles, but JSON renders ``-1e19`` as an int, which SQLite
    cannot bind (``OverflowError``). Such ints are exact doubles, so this is lossless.
    """
    if isinstance(node, dict):
        return {key: _widen_integral_literals(value) for key, value in node.items()}
    if isinstance(node, list):
        return [_widen_integral_literals(value) for value in node]
    if (
        isinstance(node, int)
        and not isinstance(node, bool)
        and (node > _INT64_MAX or node < _INT64_MIN)
    ):
        return float(node)
    return node


def parse_operand(node: object) -> Operand:
    """Decode an HTTP or gRPC wire operand into the node types."""
    if isinstance(node, dict):
        if set(node) == {"expression"}:
            return parse_operand(node["expression"])
        if set(node) == {"value"}:
            return Value(_widen_integral_literals(node["value"]))
        if set(node) == {"variable"} and isinstance(node["variable"], str):
            return Variable(node["variable"])
        if (
            set(node) == {"operator", "operands"}
            and isinstance(node["operator"], str)
            and isinstance(node["operands"], list)
        ):
            return _rewrite_set_function(
                Expr(
                    _DEPRECATED_SPELLINGS.get(node["operator"], node["operator"]),
                    tuple(parse_operand(child) for child in node["operands"]),
                )
            )
    raise UnsupportedPlanError(f"Unrecognised operand shape: {node}")


def substitute_lambda_variable(
    operand: Operand, variable_name: str, element: Any
) -> Operand:
    """Substitute a concrete element without crossing a shadowing lambda binding."""
    if isinstance(operand, Value):
        return operand
    if isinstance(operand, Variable):
        name = operand.name
        if name == variable_name:
            return Value(element)
        if name.startswith(f"{variable_name}."):
            current = element
            for segment in name[len(variable_name) + 1 :].split("."):
                if not isinstance(current, dict) or segment not in current:
                    raise UnsupportedPlanError(
                        f'Cannot resolve "{name}": collection element has no field '
                        f'"{segment}"'
                    )
                current = current[segment]
            return Value(current)
        return operand

    operator = operand.operator
    children = operand.operands
    binding = lambda_binding(operand)
    if binding is not None and binding[2].name == variable_name:
        nested_collection, nested_lambda = children
        return Expr(
            operator,
            (
                substitute_lambda_variable(nested_collection, variable_name, element),
                nested_lambda,
            ),
        )

    return Expr(
        operator,
        tuple(
            substitute_lambda_variable(child, variable_name, element)
            for child in children
        ),
    )


def substitute_lambda_operand(
    operand: Operand, variable_name: str, element: Operand
) -> Operand:
    """Substitute an element that is itself a plan operand, e.g. an attribute in ``[a, b]``.

    A field read off the element (``s.name``) follows the attribute path when the element
    is a variable, and is refused otherwise: a constructed element has no fields to read.
    """
    if isinstance(element, Value):
        return substitute_lambda_variable(operand, variable_name, element.value)
    if isinstance(operand, Value):
        return operand
    if isinstance(operand, Variable):
        name = operand.name
        if name == variable_name:
            return element
        if name.startswith(f"{variable_name}."):
            if isinstance(element, Variable):
                return Variable(element.name + name[len(variable_name) :])
            raise UnsupportedPlanError(
                f'Cannot resolve "{name}": the list element is an expression, not an '
                "attribute, so it has no field to read"
            )
        return operand

    operator = operand.operator
    children = operand.operands
    binding = lambda_binding(operand)
    if binding is not None and binding[2].name == variable_name:
        nested_collection, nested_lambda = children
        return Expr(
            operator,
            (
                substitute_lambda_operand(nested_collection, variable_name, element),
                nested_lambda,
            ),
        )

    return Expr(
        operator,
        tuple(
            substitute_lambda_operand(child, variable_name, element)
            for child in children
        ),
    )


def assert_single_variable_lambdas(operand: Operand) -> None:
    """Refuse a two-variable comprehension, e.g. ``list.exists(i, v, ...)``.

    Its first variable is the element's index, or a map's key. An operator override
    receives only the collection's rows, and a relation's rows have no position, nor a
    map attribute's keys a SQL enumeration, so neither can be bound.
    """
    if not isinstance(operand, Expr):
        return
    if operand.operator == "lambda" and len(operand.operands) != 2:
        raise UnsupportedPlanError(
            "A two-variable comprehension binds each element's index (or a map's key) "
            "beside the element, and neither has a SQL lowering: an operator override "
            "receives the collection's rows, which have no position, and a map "
            "attribute's keys cannot be enumerated"
        )
    for child in operand.operands:
        assert_single_variable_lambdas(child)


def resolve_map_member_paths(operand: Operand, attributes: frozenset[str]) -> Operand:
    """Rewrite ``m["key"]`` to the attribute path ``m.key`` when that path is mapped.

    CEL reads a map member the same way through either spelling, and both raise for a
    missing key. A key holding a ``.`` is left alone, since its path would be ambiguous.
    """
    if not isinstance(operand, Expr):
        return operand
    children = tuple(
        resolve_map_member_paths(child, attributes) for child in operand.operands
    )
    if operand.operator == "index" and len(children) == 2:
        container, key = children
        if (
            isinstance(container, Variable)
            and isinstance(key, Value)
            and isinstance(key.value, str)
            and "." not in key.value
            and f"{container.name}.{key.value}" in attributes
        ):
            return Variable(f"{container.name}.{key.value}")
    return Expr(operand.operator, children)


def declared_collection_name(expression: Expr, declared: frozenset[str]) -> str | None:
    """The attribute ``expression`` reads through its declared storage, if it reads one."""
    if expression.operator not in COLLECTION_STORAGE_OPERATORS:
        return None
    collection = expression.operands[0] if expression.operands else None
    if isinstance(collection, Variable) and collection.name in declared:
        return collection.name
    return None


def _reads_variable(operand: Operand, variable_name: str) -> bool:
    """Whether ``operand`` reads the lambda variable ``variable_name`` or a field of it."""
    if isinstance(operand, Variable):
        return operand.name == variable_name or operand.name.startswith(
            f"{variable_name}."
        )
    if isinstance(operand, Expr):
        return any(_reads_variable(child, variable_name) for child in operand.operands)
    return False


def _holds_nul(value: Any) -> bool:
    if isinstance(value, str):
        return "\0" in value
    if isinstance(value, list):
        return any(_holds_nul(member) for member in value)
    if isinstance(value, dict):
        return any(_holds_nul(k) or _holds_nul(v) for k, v in value.items())
    return False


def assert_no_nul_strings(operand: Operand) -> None:
    """PostgreSQL text cannot hold a NUL character, so binding one fails the query."""
    if isinstance(operand, Value) and _holds_nul(operand.value):
        raise UnsupportedPlanError(
            "a string constant holding a NUL character: PostgreSQL text cannot hold "
            "one, so binding it fails the query"
        )
    if isinstance(operand, Expr):
        for child in operand.operands:
            assert_no_nul_strings(child)


def assert_no_same_collection_correlation(
    operand: Operand, enclosing: tuple[tuple[str, str], ...] = ()
) -> None:
    """Refuse a nested macro over the same collection whose body reads the outer element.

    ``attr_map`` gives both lambda scopes the same unaliased table, so the inner
    subquery would compare each row with itself. That denies what CEL allows and,
    under negation, allows what it denies. See #509.
    """
    if not isinstance(operand, Expr):
        return
    binding = lambda_binding(operand)
    if binding is not None and isinstance(binding[0], Variable):
        collection, body, variable = binding
        for outer_collection, outer_variable in enclosing:
            if (
                outer_collection == collection.name
                and outer_variable != variable.name
                and _reads_variable(body, outer_variable)
            ):
                raise UnsupportedPlanError(
                    f"Cannot correlate a macro over {collection.name} nested inside "
                    "another over the same collection: attr_map gives both lambda "
                    "scopes the same table, so the inner subquery would compare each "
                    f"element with itself rather than with {outer_variable}"
                )
        assert_no_same_collection_correlation(collection, enclosing)
        assert_no_same_collection_correlation(
            body,
            tuple(scope for scope in enclosing if scope[1] != variable.name)
            + ((collection.name, variable.name),),
        )
        return
    for child in operand.operands:
        assert_no_same_collection_correlation(child, enclosing)


#: An operator the planner passes through under the name Cerbos deprecated.
_DEPRECATED_SPELLINGS = {"has_intersection": "hasIntersection"}

_SET_FUNCTIONS = frozenset({"hasAll", "hasAny", "hasOnly", "hasExactly", "isSubset"})


def _is_literal_list(operand: Operand) -> bool:
    return isinstance(operand, Value) and isinstance(operand.value, list)


def _rewrite_set_function(node: Expr) -> Operand:
    """Lower set functions with exactly one literal list to hasIntersection and isSubset."""
    if node.operator not in _SET_FUNCTIONS or len(node.operands) != 2:
        return node
    first, second = node.operands
    first_literal = _is_literal_list(first)
    if first_literal == _is_literal_list(second):
        return node
    collection, literal = (second, first) if first_literal else (first, second)
    assert isinstance(literal, Value)
    operator = node.operator
    if operator == "isSubset":
        operator = "hasOnly"
    if first_literal:
        # `literal.hasAll(c)` asks of `c` what `c.hasOnly(literal)` does, and the reverse.
        operator = {"hasAll": "hasOnly", "hasOnly": "hasAll"}.get(operator, operator)

    def contains_all() -> Operand:
        if not literal.value:
            return Expr("not", (Expr("hasIntersection", (collection, Value([]))),))
        tests = tuple(
            Expr("hasIntersection", (collection, Value([v]))) for v in literal.value
        )
        return tests[0] if len(tests) == 1 else Expr("and", tests)

    if operator == "hasAny":
        return Expr("hasIntersection", (collection, literal))
    if operator == "hasAll":
        return contains_all()
    if operator == "hasOnly":
        return Expr("isSubset", (collection, literal))
    return Expr("and", (contains_all(), Expr("isSubset", (collection, literal))))
