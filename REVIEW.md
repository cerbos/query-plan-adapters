# Review instructions

Failure in this repo means an adapter emits a filter that returns a row the PDP denies (an
over-grant). That is always Important, whatever else the diff does. A refusal where a translation
was possible is an under-grant: worth reporting, never Important on its own.

- Check every diff against [CODING_STANDARDS.md](CODING_STANDARDS.md).
- A claim about behavior needs a file and a line as evidence.
- If a bug is part of a pattern, say so and name the other adapters that share the shape, so every
  case gets fixed.
- A new or widened translation needs a conformance case, not only a unit test.
- A `conformance-ledger.json` entry added in the same PR as a fix is a red flag: check the case is
  a real store or planner limit, not a failing case parked to turn CI green.
- When null handling, `in`, negation or string ordering changes, check the explicit and omitted
  null conventions and every store leg: past over-grants hid there.
- When a translation compares a mapped field, ask what column type the field can be: enum, uuid,
  ObjectId, single-precision float, char(n), date, decimal. A store compares those by its own rules
  (case, padding, declaration order, widening), so a translation proven on text and doubles can
  over-grant on them. An unrecognised type must be refused at mapping, and a recognised one needs a
  `column/*` case (conformance/README.md, "Typed columns").
- Skip lockfiles, generated code (`conformance/golden/`, `_planner_operators.*`) and anything CI
  already checks.
- Style and naming are a Nit. Report five at most.
