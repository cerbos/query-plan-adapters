import type { AnyColumn } from "drizzle-orm";

import { UnsupportedQueryPlanError } from "./errors";

/**
 * The column types the adapter knows how to read as the CEL value `check()` receives, keyed by
 * `columnType`. A column of any other type is refused where a plan reads it: its SQL comparisons
 * follow the store's rules for that type, which can return rows the PDP denies.
 */
const RECOGNISED_COLUMN_TYPES = new Set([
  "PgText",
  "PgVarchar",
  "PgChar",
  "PgUUID",
  "PgEnumColumn",
  "PgEnumObjectColumn",
  "PgInteger",
  "PgSmallInt",
  "PgSerial",
  "PgSmallSerial",
  "PgBigInt53",
  "PgBigSerial53",
  "PgBigInt64",
  "PgBigSerial64",
  "PgDoublePrecision",
  "PgReal",
  "PgDateString",
  "PgNumericNumber",
  "PgBoolean",
  "PgTimestamp",
  "PgTimestampString",
  "PgJson",
  "PgJsonb",
  "PgArray",
  "MySqlText",
  "MySqlVarChar",
  "MySqlChar",
  "MySqlEnumColumn",
  "MySqlEnumObjectColumn",
  "MySqlTinyInt",
  "MySqlSmallInt",
  "MySqlMediumInt",
  "MySqlInt",
  "MySqlSerial",
  "MySqlBigInt53",
  "MySqlBigInt64",
  "MySqlDouble",
  "MySqlReal",
  "MySqlFloat",
  "MySqlDecimalNumber",
  "MySqlBoolean",
  "MySqlDateString",
  "MySqlDateTime",
  "MySqlDateTimeString",
  "MySqlTimestamp",
  "MySqlTimestampString",
  "MySqlJson",
  "SQLiteText",
  "SQLiteTextJson",
  "SQLiteInteger",
  "SQLiteReal",
  "SQLiteNumericNumber",
  "SQLiteBoolean",
  "SQLiteTimestamp",
]);

const DATE_REASON =
  "Drizzle reads it as a JavaScript Date, which the application may send as a timestamp or as " +
  "any spelling of the day, and the plan cannot see which. Declare it with { mode: \"string\" }";

const STRING_NUMBER_REASON =
  "Drizzle reads it as a string of digits, and the store compares a constant with it as a number, " +
  "so \"1.5\" matches 1.50: whether check() receives the string or a number is the application's " +
  "choice, which the plan cannot see. Declare the column with { mode: \"number\" }";

const REFUSAL_REASONS = new Map([
  ["PgDate", DATE_REASON],
  ["MySqlDate", DATE_REASON],
  ["PgNumeric", STRING_NUMBER_REASON],
  ["PgNumericBigInt", STRING_NUMBER_REASON],
  ["PgBigIntString", STRING_NUMBER_REASON],
  ["MySqlDecimal", STRING_NUMBER_REASON],
  ["MySqlDecimalBigInt", STRING_NUMBER_REASON],
  ["MySqlBigIntString", STRING_NUMBER_REASON],
  ["SQLiteNumeric", STRING_NUMBER_REASON],
  ["SQLiteNumericBigInt", STRING_NUMBER_REASON],
]);

/** Throws unless the adapter knows how CEL reads `column`'s values. */
export const assertRecognisedColumnType = (column: AnyColumn, reference: string): void => {
  if (RECOGNISED_COLUMN_TYPES.has(column.columnType)) return;

  const reason =
    REFUSAL_REASONS.get(column.columnType) ??
    "the adapter has no CEL reading for this column type. Map the attribute onto a text, integer, " +
      "floating-point, boolean or timestamp column, or give it a transform";

  throw new UnsupportedQueryPlanError(
    `Cannot translate '${reference}': its ${column.columnType} column is refused because ${reason}`,
  );
};
