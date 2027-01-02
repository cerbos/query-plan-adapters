import { sql } from "drizzle-orm";
import type { SQL } from "drizzle-orm";

import { not } from "./compat";

/** Never-NULL conditions that hold exactly when a three-valued condition is TRUE, NULL or FALSE. */
interface Facets {
  readonly whenTrue: SQL;
  readonly whenNull: SQL;
  readonly whenFalse: SQL;
}

const facets = new WeakMap<SQL, Facets>();

const withFacets = (value: SQL, of: Facets): SQL => {
  facets.set(value, of);

  return value;
};

/**
 * A condition that is TRUE on `decisive`, otherwise NULL on `unknown`, otherwise the opposite of
 * `decidesTrue`. Both witnesses must be never NULL. An enclosing macro reads the value's facets
 * instead of the whole CASE, so nesting grows the SQL quadratically rather than doubling it.
 */
export const triState = (decisive: SQL, unknown: SQL, decidesTrue: boolean): SQL => {
  const otherwise = sql`not (${decisive}) and not (${unknown})`;
  const whenNull = sql`not (${decisive}) and ${unknown}`;

  return withFacets(
    decidesTrue
      ? sql`(case when ${decisive} then true when ${unknown} then null else false end)`
      : sql`(case when ${decisive} then false when ${unknown} then null else true end)`,
    decidesTrue
      ? { whenTrue: decisive, whenNull, whenFalse: otherwise }
      : { whenTrue: otherwise, whenNull, whenFalse: decisive },
  );
};

/** `not (condition)`, keeping the facets of a three-valued condition. */
export const negate = (condition: SQL): SQL => {
  const of = facets.get(condition);
  const negated = not(condition);

  return of === undefined
    ? negated
    : withFacets(negated, { whenTrue: of.whenFalse, whenNull: of.whenNull, whenFalse: of.whenTrue });
};

/** A condition with the same TRUE rows, for a position that reads NULL as FALSE. */
export const truthy = (condition: SQL): SQL => facets.get(condition)?.whenTrue ?? sql`(${condition})`;

export const isNullOf = (condition: SQL): SQL =>
  facets.get(condition)?.whenNull ?? sql`(${condition}) is null`;

export const isFalseOf = (condition: SQL): SQL =>
  facets.get(condition)?.whenFalse ?? sql`(${condition}) is false`;
