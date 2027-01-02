import { sql } from "drizzle-orm";
import type { SQL } from "drizzle-orm";

import { not } from "./compat";

/** Never-NULL conditions that hold exactly when a three-valued condition is TRUE or FALSE. */
interface Facets {
  readonly whenTrue: SQL;
  readonly whenFalse: SQL;
}

const facets = new WeakMap<SQL, Facets>();

const withFacets = (value: SQL, of: Facets): SQL => {
  facets.set(value, of);

  return value;
};

/**
 * A condition that is TRUE on `whenTrue`, FALSE on `whenFalse` and NULL on neither. Both must be
 * never NULL and never both hold. An enclosing macro reads one facet per witness instead of the
 * whole CASE, so each nesting level states its body once per facet and the SQL grows linearly.
 */
export const triState = (whenTrue: SQL, whenFalse: SQL): SQL =>
  withFacets(sql`(case when ${whenTrue} then true when ${whenFalse} then false end)`, {
    whenTrue,
    whenFalse,
  });

/** `not (condition)`, keeping the facets of a three-valued condition. */
export const negate = (condition: SQL): SQL => {
  const of = facets.get(condition);
  const negated = not(condition);

  return of === undefined ? negated : withFacets(negated, { whenTrue: of.whenFalse, whenFalse: of.whenTrue });
};

/** A condition with the same TRUE rows, for a position that reads NULL as FALSE. */
export const truthy = (condition: SQL): SQL => facets.get(condition)?.whenTrue ?? sql`(${condition})`;

export const isTrueOf = (condition: SQL): SQL =>
  facets.get(condition)?.whenTrue ?? sql`(${condition}) is true`;

export const isFalseOf = (condition: SQL): SQL =>
  facets.get(condition)?.whenFalse ?? sql`(${condition}) is false`;
