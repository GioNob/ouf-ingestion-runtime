#!/usr/bin/env bash
set -euo pipefail

if ! [[ ${1:-} =~ ^[a-f0-9]{7,40}$ ]]; then
  echo 'Expected an immutable predecessor commit SHA' >&2
  exit 2
fi
previous=$(git rev-parse --verify "$1^{commit}")
[[ "$previous" == "$1"* ]] || { echo 'Predecessor did not resolve to the requested SHA' >&2; exit 2; }
candidate=$(git rev-parse --verify 'HEAD^{commit}')
scratch=$(mktemp -d "${RUNNER_TEMP:-/tmp}/ingestion-return.XXXXXXXX")
name=$(basename "$scratch")
cleanup() {
  docker rm -f "$name-old" "$name-new" "$name-off" "$name-enabled" "$name-next" "$name-vertical" "$name-gateway" >/dev/null 2>&1 || true
  rm -rf -- "$scratch"
}
trap cleanup EXIT

build() {
  local role=$1 revision=$2
  local archive="$scratch/$role.tar" source="$scratch/$role" package="$scratch/$role-package"
  mkdir -p "$source" "$package/build/target"
  git archive --format=tar --output="$archive" "$revision"
  tar -xf "$archive" -C "$source"
  (
    cd "$source"
    bash scripts/install-authorization-sdk.sh
    mvn -B -ntp -DskipTests package
  )
  ln -- "$source"/target/ingestion-runtime-*.jar "$package/build/target/"
  # The two Dockerfile layouts copy the JAR from different stages and paths.
  docker build --iidfile "$scratch/$role.id" \
    --build-context "build=$package" \
    --build-context "application-package=$package/build/target" \
    --label "org.opencontainers.image.revision=$revision" - < "$archive"
}
verify() {
  local role=$1 revision=$2 id label
  id=$(cat "$scratch/$role.id")
  label=$(docker image inspect "$id" --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')
  [[ "$label" == "$revision" ]] || { echo "$role image revision mismatch" >&2; return 1; }
  echo "$role revision=$revision image=$id"
  git ls-tree --name-only "$revision:src/main/resources/db/migration" | \
    grep -E '^V.+__.+\.sql$' | LC_ALL=C sort > "$scratch/$role.migrations"
}
if [[ -n "${GH_TOKEN:-}" ]]; then
  python3 scripts/ci/predecessor_asset.py recover "$previous" "$scratch"
fi
unset GH_TOKEN
if [[ ! -f "$scratch/old.id" ]]; then
  build old "$previous"
fi
verify old "$previous"
build new "$candidate"
verify new "$candidate"
node scripts/ci/predecessor-scenario.mjs "$scratch" "$name"
