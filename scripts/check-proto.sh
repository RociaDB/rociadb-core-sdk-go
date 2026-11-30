#!/usr/bin/env bash
# Checks that proto/rocia/v1/rocia.proto is byte-for-byte the published
# contract for the version written in proto/CONTRACT. Needs network access.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
contract="$(tr -d '[:space:]' < "$root/proto/CONTRACT")"
url="https://raw.githubusercontent.com/RociaDB/rociadb-sdks/main/proto/v${contract}/rocia.proto"
local_file="$root/proto/rocia/v1/rocia.proto"

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT

curl --fail --silent --show-error --location "$url" --output "$tmp"

if cmp -s "$tmp" "$local_file"; then
  echo "proto/rocia/v1/rocia.proto matches contract ${contract}"
else
  echo "DRIFT: ${local_file} differs from the published contract ${contract} (${url})" >&2
  exit 1
fi
