#!/usr/bin/env bash
# Fails unless VERSION is the lower bound of one alternative of PACKAGE's peer range in
# ./package.json, so a CI floor leg cannot drift from the range it claims to test.
#
#   ../tools/ci/assert-peer-floor.sh drizzle-orm 0.44.0
set -euo pipefail

package="$1"
version="$2"

node - "$package" "$version" <<'JS'
const [pkg, version] = process.argv.slice(2);
const range = require(`${process.cwd()}/package.json`).peerDependencies?.[pkg];
if (!range) throw new Error(`${pkg} is not a peer dependency`);
const floors = range.split("||").map((a) => a.trim().replace(/^(\^|~|>=)/, ""));
if (!floors.includes(version)) {
  throw new Error(`${version} is not a lower bound of ${pkg}'s peer range ${range}`);
}
console.log(`${pkg}@${version} is the floor of "${range}"`);
JS
