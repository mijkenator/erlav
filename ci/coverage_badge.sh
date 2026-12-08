#!/usr/bin/env bash
# Turns gcovr's coverage-summary.json into a Shields.io "endpoint" badge JSON
# (https://shields.io/badges/endpoint-badge) showing the line coverage.
#
# Usage: ci/coverage_badge.sh [coverage-summary.json] > coverage.json
set -euo pipefail

in="${1:-coverage-summary.json}"

python3 - "$in" <<'PY'
import json, sys

pct = json.load(open(sys.argv[1]))["line_percent"]
if pct >= 90:
    color = "brightgreen"
elif pct >= 80:
    color = "green"
elif pct >= 70:
    color = "yellow"
elif pct >= 60:
    color = "orange"
else:
    color = "red"

print(json.dumps({
    "schemaVersion": 1,
    "label": "coverage",
    "message": "%.1f%%" % pct,
    "color": color,
}))
PY
