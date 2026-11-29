#!/usr/bin/env bash
set -euo pipefail

fixtures="$(mktemp -d)"
trap 'rm -f "$fixtures"/{mvn,sleep,attempts,waits}; rmdir "$fixtures"' EXIT
export FIXTURES="$fixtures"
export PATH="$fixtures:$PATH"

cat > "$fixtures/mvn" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
test "$*" = '-B -ntp -f .pairwise/onboarding/pom.xml -DskipTests package'
printf 'attempt\n' >> "$FIXTURES/attempts"
if [[ "$SCENARIO" == recovery && $(wc -l < "$FIXTURES/attempts") == 2 ]]; then
  exit 0
fi
reason='Remote host terminated the handshake'
if [[ "$SCENARIO" == certificate ]]; then
  reason='PKIX path building failed: unable to find valid certification path'
fi
printf '[ERROR] Could not transfer artifact org.geotools:gt-shapefile:pom:35.0 from/to osgeo-release (https://repo.osgeo.org/repository/release/): %s\n' "$reason"
exit 1
SH

cat > "$fixtures/sleep" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "$1" >> "$FIXTURES/waits"
SH
chmod +x "$fixtures/mvn" "$fixtures/sleep"

check() {
  local scenario="$1" expected_status="$2" expected_attempts="$3" status=0
  local -a waits
  : > "$fixtures/attempts"
  : > "$fixtures/waits"
  SCENARIO="$scenario" bash scripts/ci/retry-osgeo-geotools.sh \
    -B -ntp -f .pairwise/onboarding/pom.xml -DskipTests package || status=$?
  test "$status" -eq "$expected_status"
  test "$(wc -l < "$fixtures/attempts")" -eq "$expected_attempts"
  mapfile -t waits < "$fixtures/waits"
  test "${#waits[@]}" -eq "$((expected_attempts - 1))"
  if (( expected_attempts > 1 )); then
    test "${waits[0]}" -ge 5 && test "${waits[0]}" -le 6
  fi
  if (( expected_attempts > 2 )); then
    test "${waits[1]}" -ge 15 && test "${waits[1]}" -le 18
  fi
}

check recovery 0 2
check exhaustion 1 3
check certificate 1 1
