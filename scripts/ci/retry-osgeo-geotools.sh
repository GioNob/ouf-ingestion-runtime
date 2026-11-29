#!/usr/bin/env bash
set -euo pipefail

log="$(mktemp)"
trap 'rm -f "$log"' EXIT

# CI can rebuild the same Onboarding package using its existing Maven repository.
# Limit recovery to two retries for the observed OSGeo peer disconnect.
for delay in 5 15 0; do
  status=(0 0)
  mvn "$@" 2>&1 | tee "$log" || status=("${PIPESTATUS[@]}")
  if (( status[1] != 0 )); then
    exit "${status[1]}"
  fi
  if (( status[0] != 1 || delay == 0 )); then
    exit "${status[0]}"
  fi

  if ! awk '
    /\[ERROR\].*(Could not transfer artifact|Could not find artifact)/ {
      if ($0 !~ /Could not transfer artifact org\.geotools:[^ ]+ from\/to osgeo-release \(https:\/\/repo\.osgeo\.org\/repository\/release\/\): Remote host terminated the handshake([ (]|$)/) {
        exit 1
      }
      interrupted = 1
    }
    END { if (!interrupted) exit 1 }
  ' "$log"; then
    exit "${status[0]}"
  fi

  wait_seconds=$((delay + RANDOM % (delay / 5 + 1)))
  printf 'OSGeo interrupted the GeoTools download. Retrying in %s s.\n' "$wait_seconds" >&2
  sleep "$wait_seconds"
done
