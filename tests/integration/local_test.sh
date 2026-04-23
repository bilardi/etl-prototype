#!/bin/bash
set -euo pipefail

JSON_FILE="${1:?usage: local_test.sh <json_file>}"
WORKSPACE="$(pwd)"

SCRIPT=$(jq -r '.Arguments["--SCRIPT_PATH"]' "$JSON_FILE")
ARGS=$(jq -r '
  .Arguments
  | to_entries
  | map(select(.key != "--SCRIPT_PATH"))
  | map("\(.key) \(.value)")
  | .[]
' "$JSON_FILE")

echo "[local_test] Installing glue_common in editable mode from ${WORKSPACE}"
pip3 install --no-warn-script-location --quiet -e "${WORKSPACE}"

echo "[local_test] Launching ${SCRIPT} with args:"
echo "${ARGS}" | sed 's/^/  /'

# shellcheck disable=SC2086
python3 "${SCRIPT}" ${ARGS}
