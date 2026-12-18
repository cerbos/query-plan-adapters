#!/usr/bin/env bash
# Runs the ActiveRecord adapter's suites in Docker. None needs a PDP: the conformance suite
# replays the plans and decisions recorded in ../conformance/golden/.
#
#   ./scripts/test.sh                                    # all the specs
#   ./scripts/test.sh spec/conformance_spec.rb
#   ADAPTER_TEST_DB=postgres ./scripts/test.sh spec/conformance_spec.rb   # or mysql, mariadb
#   ADAPTER_TEST_DB=mariadb ADAPTER_TEST_MARIADB_IMAGE_FILE=MARIADB_NEXT_IMAGE ./scripts/test.sh spec/conformance_spec.rb
#   RUBY_VERSION=3.3 ACTIVERECORD_VERSION=7.1 ./scripts/test.sh
set -euo pipefail

cd "$(dirname "$0")/.."

export RUBY_VERSION="${RUBY_VERSION:-4.0}"
export ACTIVERECORD_VERSION="${ACTIVERECORD_VERSION:-8.1}"
export ADAPTER_TEST_DB="${ADAPTER_TEST_DB:-sqlite}"
POSTGRES_IMAGE="$(<POSTGRES_IMAGE)"
MYSQL_IMAGE="$(<MYSQL_IMAGE)"
mariadb_image_file="${ADAPTER_TEST_MARIADB_IMAGE_FILE:-MARIADB_IMAGE}"
case "${mariadb_image_file}" in
  MARIADB_IMAGE | MARIADB_NEXT_IMAGE) ;;
  *) echo "ADAPTER_TEST_MARIADB_IMAGE_FILE must be MARIADB_IMAGE or MARIADB_NEXT_IMAGE" >&2; exit 2 ;;
esac
MARIADB_IMAGE="$(<"${mariadb_image_file}")"
export POSTGRES_IMAGE MYSQL_IMAGE MARIADB_IMAGE

case "${ADAPTER_TEST_DB}" in
  sqlite) ;;
  postgres | mysql | mariadb) export COMPOSE_PROFILES="${ADAPTER_TEST_DB}" ;;
  *)
    echo "ADAPTER_TEST_DB must be sqlite, postgres, mysql or mariadb, not '${ADAPTER_TEST_DB}'" >&2
    exit 1
    ;;
esac

cleanup() { docker compose down --volumes --remove-orphans >/dev/null 2>&1 || true; }
trap cleanup EXIT

echo "==> Ruby ${RUBY_VERSION}, ActiveRecord ${ACTIVERECORD_VERSION}, ${ADAPTER_TEST_DB}"
docker compose build tests
if [[ "${ADAPTER_TEST_DB}" != sqlite ]]; then
  docker compose up --detach --wait "${ADAPTER_TEST_DB}"
fi
# A fuzz run is recorded outside the repository, so it is mounted at its own path.
fuzz_args=()
if [[ -n "${QPA_FUZZ_DIR:-}" ]]; then
  fuzz_args=(-v "${QPA_FUZZ_DIR}:${QPA_FUZZ_DIR}" -e QPA_FUZZ_DIR)
fi
docker compose run --rm "${fuzz_args[@]}" tests bundle exec rspec "$@"
