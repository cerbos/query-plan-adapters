# Changelog

## Unreleased

- `chromadb` is now a peer dependency (`^3.2.2`) instead of a dependency. The adapter imports
  only its `Where` type, so it no longer installs a second copy of the client beside yours. Under
  pnpm or Yarn, declare `chromadb` in your own `package.json` if you have not already.

- **Breaking:** the `@cerbos/core` peer range is `^0.33.0`; 0.32 is dropped. No CI job ran 0.32, and every current `@cerbos/http` and `@cerbos/grpc` release depends on `@cerbos/core` 0.33, a copy the adapter must share.

## v0.3.0

- Translates `hasAll`, `hasAny`, `hasOnly` and `hasExactly` (CEL list functions from Cerbos
  0.58) against a literal list, as the `hasIntersection` and `isSubset` the adapter already
  lowers. A shape that rewrites to one the adapter refuses is refused the same way.
## v0.2.1

### Fixed over-grants

- A fractional literal compared with integer metadata (`x == 0.3`, `x > 2.5`, `x in [0.3]`) matched as if truncated toward zero, because the Chroma server truncates the literal and the client stores whole-valued doubles as integers. The literal is now bounded by the integers on either side of it (#732).

### Other changes

- Anything in place of a lambda that is not a `lambda` is refused with `UnsupportedOperatorError` (#756).
- The package no longer ships the test suites or the conformance harness (#751).
