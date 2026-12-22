---
name: verify
description: Check a change in this repo before reporting it done or opening a PR. Use after any edit to an adapter, conformance/, demo/ or a workflow.
---

# Verify a change

Done means every check below that the diff touches has passed, and the report quotes its output.
The Stop hook runs part of this on a local machine only; a cloud session runs none of it unless you
do.

1. **Corpus.** If anything under `conformance/` changed, run `conformance/scripts/validate-corpus.sh`.
   If cases or goldens changed, also run `go -C conformance/generator run . -check`.
2. **Every touched adapter's conformance harness, on every store leg.**
   `conformance/scripts/run-harness.sh --list` names the legs; run them one at a time with
   `conformance/scripts/run-harness.sh <adapter> <leg>`. A change to `conformance/` touches every
   adapter. Docker store legs that cannot start here are named in the report, not skipped silently.
3. **Every touched adapter's full suite**, from the table in its README's "Development" section.
   The harness covers conformance cases only: an adapter fix that passes it can still fail the unit,
   typecheck or example jobs in CI.
4. **The example**, if the adapter's public API or `demo/` changed: `demo/scripts/run-example.sh <adapter>`.
5. **Column types.** If the change reads a field's type or adds a mapping, run the `column/*` cases
   on every leg, and check a column type the harness does not store is refused at mapping rather
   than translated as text or a double.
6. **Try to make it fail.** For a translation fix, revert the fix and rerun the case it adds: the
   case must fail without it. For a new refusal, show the refusal type and message.
7. **Changelog.** Shipped code under an adapter changed: a line under `## Unreleased` in its
   `CHANGELOG.md`, or the PR carries the `no-changelog` label.

Never edit a golden, a case's expected rows or a ledger entry to turn a check green. A ledger entry
is added only after watching the case fail on a real store limit (conformance/README.md, "Changing
how a condition is translated"). If a check looks wrong or a store is unreachable, stop and say so.
