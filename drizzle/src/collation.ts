import { sql } from "drizzle-orm";
import type { AnyColumn, SQL } from "drizzle-orm";

import { isNumber } from "./narrowing";

const MYSQL_TEXT = new Set([
  "MySqlVarChar",
  "MySqlChar",
  "MySqlText",
  "MySqlEnumColumn",
  "MySqlEnumObjectColumn",
  "MySqlDateString",
]);

const PG_AS_TEXT = new Set(["PgUUID", "PgEnumColumn", "PgEnumObjectColumn", "PgDateString"]);
const PG_TEXT = new Set(["PgVarchar", "PgChar", "PgText", ...PG_AS_TEXT]);

/**
 * A column read as the value the driver hands the application, which is what `check()` sees.
 * The store would otherwise compare in the column's own type: a `uuid`, enum or `date` reads a text
 * constant as one of its own, matching upper-case hex or `"2024-1-5"` and failing the query on a
 * string it cannot parse, and an enum orders by declaration; a PostgreSQL `char(n)` ignores its
 * padding, which the driver returns; a single-precision float compares its stored value, which
 * the driver reads back as the shortest decimal that round-trips, as a cast to text prints it; a
 * decimal in number mode keeps digits a double drops.
 */
const driverValue = (column: AnyColumn, expr: SQL): SQL => {
  if (PG_AS_TEXT.has(column.columnType)) return sql`(${expr})::text`;

  switch (column.columnType) {
    case "PgChar":
      return sql`rpad((${expr})::text, ${sql.raw(String(charLength(column)))})`;
    case "PgReal":
      return sql`((${expr})::text)::double precision`;
    case "MySqlFloat":
      return sql`cast(cast(${expr} as char) as double)`;
    case "MySqlDateString":
      return sql`cast(${expr} as char)`;
    case "PgNumericNumber":
      return sql`(${expr})::double precision`;
    case "MySqlDecimalNumber":
      return sql`cast(${expr} as double)`;
    default:
      return expr;
  }
};

/** A `char` column's declared length: PostgreSQL reads a bare `char` as `char(1)`. */
const charLength = (column: AnyColumn): number =>
  "length" in column && isNumber(column.length) ? column.length : 1;

/**
 * A string column read the way CEL compares strings: byte for byte. MySQL's default collation,
 * `utf8mb4_0900_ai_ci`, folds case and accents, so every MySQL string column is compared under
 * `utf8mb4_0900_bin`, which is byte-exact and NO PAD; an explicit COLLATE on one operand decides
 * the comparison whatever the other operand's collation. PostgreSQL equality is exact under any
 * deterministic collation, but a linguistic collation orders strings out of code-point order, so
 * an ordering reads a PostgreSQL string column under `"C"`. Other column types (a datetime in
 * string mode, say) are left as they are.
 */
export const exactString = (column: AnyColumn, expr: SQL = sql`${column}`): SQL =>
  MYSQL_TEXT.has(column.columnType)
    ? sql`(${driverValue(column, expr)} collate utf8mb4_0900_bin)`
    : driverValue(column, expr);

export const exactOrdering = (column: AnyColumn, expr: SQL = sql`${column}`): SQL =>
  PG_TEXT.has(column.columnType)
    ? sql`(${driverValue(column, expr)} collate "C")`
    : exactString(column, expr);

/** Both sides of an ordering under `"C"`, when either is a PostgreSQL string column. */
export const exactPgOrdering = (
  columns: readonly (AnyColumn | undefined)[],
  left: SQL,
  right: SQL,
): [SQL, SQL] =>
  columns.some((column) => column !== undefined && PG_TEXT.has(column.columnType))
    ? [sql`(${left} collate "C")`, sql`(${right} collate "C")`]
    : [left, right];
