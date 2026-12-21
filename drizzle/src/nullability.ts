import { Column, Param, SQL, StringChunk, getTableName, is } from "drizzle-orm";
import type { SQLChunk } from "drizzle-orm";

import { columnTable } from "./compat";
import { isBoolean, isNumber, isString } from "./narrowing";

type Token =
  | { kind: "symbol"; text: string }
  | { kind: "column"; key: string; notNull: boolean }
  | { kind: "value" }
  | { kind: "other" };

const LEXEME = /\s+|(<>|<=|>=|=|<|>|\(|\)|,)|([A-Za-z_][A-Za-z0-9_]*)|(\d+)|(.)/gs;
const COMPARISONS = new Set(["=", "<>", "<", "<=", ">", ">="]);

const valueToken = <T>(value: T): Token =>
  isString(value) || isBoolean(value) || (isNumber(value) && Number.isFinite(value))
    ? { kind: "value" }
    : { kind: "other" };

const tokenize = (chunk: SQLChunk, tokens: Token[]): Token[] => {
  if (Array.isArray(chunk)) {
    tokens.push({ kind: "symbol", text: "(" });

    chunk.forEach((item: SQLChunk, index) => {
      if (index > 0) tokens.push({ kind: "symbol", text: "," });

      tokenize(item, tokens);
    });

    tokens.push({ kind: "symbol", text: ")" });
  } else if (is(chunk, StringChunk)) {
    for (const [, symbol, word, digits, other] of [chunk.value].flat().join("").matchAll(LEXEME)) {
      if (symbol !== undefined) tokens.push({ kind: "symbol", text: symbol });
      else if (word !== undefined) tokens.push({ kind: "symbol", text: word.toLowerCase() });
      else if (digits !== undefined) tokens.push({ kind: "value" });
      else if (other !== undefined) tokens.push({ kind: "other" });
    }
  } else if (is(chunk, Column)) {
    tokens.push({
      kind: "column",
      key: `${getTableName(columnTable(chunk))}.${chunk.name}`,
      notNull: chunk.notNull,
    });
  } else if (is(chunk, Param)) {
    tokens.push(valueToken(chunk.value));
  } else if (is(chunk, SQL)) {
    for (const inner of chunk.queryChunks) tokenize(inner, tokens);
  } else {
    tokens.push(valueToken(chunk));
  }

  return tokens;
};

/**
 * Whether `condition` is proven never to be SQL NULL: comparisons and `in` over NOT NULL columns
 * and bound non-null constants (collated or converted), `is [not] null`, and `and` / `or` / `not` of those. A conjunct
 * after `column is not null` may read that column. Anything else proves nothing.
 */
export const neverNull = (condition: SQL): boolean => {
  const tokens = tokenize(condition, []);
  let at = 0;

  const symbolAt = (index: number, text: string): boolean => {
    const token = tokens[index];

    return token?.kind === "symbol" && token.text === text;
  };

  const take = (text: string): boolean => {
    if (!symbolAt(at, text)) return false;

    at++;

    return true;
  };

  const operand = (guarded: ReadonlySet<string>): boolean => {
    const token = tokens[at];

    if (token?.kind === "value") {
      at++;

      return true;
    }

    if (token?.kind === "column") {
      at++;

      return token.notNull || guarded.has(token.key);
    }

    if (take("convert")) {
      if (!take("(") || !operand(guarded) || !take("using")) return false;

      return tokens[at++]?.kind === "symbol" && take(")");
    }

    if (!take("(") || !operand(guarded) || !take("collate")) return false;

    return tokens[at++]?.kind === "symbol" && take(")");
  };

  const operandList = (guarded: ReadonlySet<string>): boolean => {
    if (!take("(") || !operand(guarded)) return false;

    while (take(",")) {
      if (!operand(guarded)) return false;
    }

    return take(")");
  };

  const predicate = (guarded: ReadonlySet<string>): boolean => {
    const start = at;

    if (operand(guarded)) {
      const token = tokens[at];

      if (token?.kind === "symbol" && COMPARISONS.has(token.text)) {
        at++;

        return operand(guarded);
      }

      if (take("in")) return operandList(guarded);
    }

    at = start;

    if (tokens[at]?.kind === "column" && symbolAt(at + 1, "is")) {
      at += 2;
      take("not");

      return take("null");
    }

    return take("(") && disjunction(guarded) && take(")");
  };

  const negation = (guarded: ReadonlySet<string>): boolean =>
    take("not") ? negation(guarded) : predicate(guarded);

  const conjunction = (guarded: ReadonlySet<string>): boolean => {
    const known = new Set(guarded);

    do {
      const start = at;
      const token = tokens[start];

      if (!negation(known)) return false;

      if (
        token?.kind === "column" &&
        at === start + 4 &&
        symbolAt(start + 1, "is") &&
        symbolAt(start + 2, "not")
      ) {
        known.add(token.key);
      }
    } while (take("and"));

    return true;
  };

  const disjunction = (guarded: ReadonlySet<string>): boolean => {
    do {
      if (!conjunction(guarded)) return false;
    } while (take("or"));

    return true;
  };

  return disjunction(new Set()) && at === tokens.length;
};
