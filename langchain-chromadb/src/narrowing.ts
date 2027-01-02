import type {
  PlanExpression,
  PlanExpressionOperand,
  PlanExpressionValue,
  PlanExpressionVariable,
  Value,
} from "@cerbos/core";

export const isString = <T>(value: T): value is T & string => typeof value === "string";

export const isNumber = <T>(value: T): value is T & number => typeof value === "number";

export const isBoolean = <T>(value: T): value is T & boolean => typeof value === "boolean";

export const isBigint = <T>(value: T): value is T & bigint => typeof value === "bigint";

export const isTypeofObject = <T>(value: T): value is T & (object | null) => typeof value === "object";

export const isFunction = <T>(value: T): value is Extract<T, Function> => typeof value === "function";

export const isObject = <T>(value: T): value is T & object => typeof value === "object" && value !== null;

export const typeofValue = (value: Value): "string" | "number" | "boolean" | "object" =>
  isString(value) ? "string" : isNumber(value) ? "number" : isBoolean(value) ? "boolean" : "object";

const hasKey = <T extends object>(table: T, key: PropertyKey): key is keyof T => Object.hasOwn(table, key);

export const lookup = <T extends object>(table: T, key: PropertyKey): T[keyof T] | undefined =>
  hasKey(table, key) ? table[key] : undefined;

const missingOperand = (): never => {
  throw new Error("An expression is missing an operand");
};

export const single = <T>([a]: readonly T[]): [T] => [a ?? missingOperand()];

export const pair = <T>([a, b]: readonly T[]): [T, T] => [a ?? missingOperand(), b ?? missingOperand()];

export const triple = <T>([a, b, c]: readonly T[]): [T, T, T] => [
  a ?? missingOperand(),
  b ?? missingOperand(),
  c ?? missingOperand(),
];

// Operands are classified by shape, never with `instanceof`. `instanceof` is nominal, so it
// answers "was this built by MY copy of @cerbos/core?" rather than "what kind of operand is
// this?" — and a consumer whose Cerbos client resolves a different copy of core than this
// adapter does is an ordinary npm outcome, not a misconfiguration. No dependency declaration
// prevents it: npm resolves a peer to the highest version satisfying it, not the one that
// dedupes with the rest of the tree, so every range leaves some consumer with two copies
// (cerbos/query-plan-adapters#419). The three operand types have disjoint shapes, so matching
// on them is exact and survives however many copies exist. Same trio as every other adapter.
export const isExpression = (e: PlanExpressionOperand): e is PlanExpression =>
  "operator" in e;

export const isValue = (e: PlanExpressionOperand): e is PlanExpressionValue =>
  "value" in e;

export const isVariable = (e: PlanExpressionOperand): e is PlanExpressionVariable =>
  "name" in e;
