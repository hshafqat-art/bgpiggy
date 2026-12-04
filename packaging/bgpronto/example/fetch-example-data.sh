#!/usr/bin/env bash
set -Eeuo pipefail

DESTINATION="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)/data}"
FILE_NAME="updates.20100227.1600.gz"
URL="https://raw.githubusercontent.com/bgpkit/bgpkit-parser/main/tests/fixtures/ripe/rrc03/2010.02/updates.20100227.1600.first-796-records.gz"
EXPECTED_SHA256="cca59f359818c3dacc18014e50ce3b656cbc4d86be97cbfbdd6771047a2e71fd"

mkdir -p "$DESTINATION"
TARGET="$DESTINATION/$FILE_NAME"

sha256_value() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    printf 'Neither sha256sum nor shasum is available.\n' >&2
    return 1
  fi
}

if [[ -f "$TARGET" ]] && [[ "$(sha256_value "$TARGET")" == "$EXPECTED_SHA256" ]]; then
  printf 'Example MRT fixture already present: %s\n' "$TARGET"
  exit 0
fi

command -v curl >/dev/null 2>&1 || {
  printf 'curl is required to download the example fixture.\n' >&2
  exit 1
}

TEMP_FILE="$TARGET.part"
trap 'rm -f "$TEMP_FILE"' EXIT
curl --fail --location --silent --show-error "$URL" --output "$TEMP_FILE"

ACTUAL_SHA256="$(sha256_value "$TEMP_FILE")"
if [[ "$ACTUAL_SHA256" != "$EXPECTED_SHA256" ]]; then
  printf 'Checksum mismatch for %s\nexpected: %s\nactual:   %s\n' \
    "$FILE_NAME" "$EXPECTED_SHA256" "$ACTUAL_SHA256" >&2
  exit 1
fi

mv "$TEMP_FILE" "$TARGET"
trap - EXIT
printf 'Downloaded verified example MRT fixture: %s\n' "$TARGET"

