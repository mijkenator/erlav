#!/usr/bin/env bash
# Commits a badge JSON to the `badges` branch as coverage.json, creating the
# branch (with no history from master) the first time. A run whose JSON is
# identical to the one already there pushes nothing.
#
# This REWRITES THE WORKING TREE (it checks out the badges branch), so it is
# meant for a throwaway CI checkout, not a developer's clone.
#
# Usage: ci/publish_coverage_badge.sh <badge.json> [remote]
set -euo pipefail

file="${1:?usage: $0 <badge.json> [remote]}"
remote="${2:-origin}"
branch=badges

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cp "$file" "$tmp/coverage.json"
msg="coverage badge: $(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["message"])' "$tmp/coverage.json")"

git config user.name  >/dev/null 2>&1 || git config user.name  "github-actions[bot]"
git config user.email >/dev/null 2>&1 || git config user.email "41898282+github-actions[bot]@users.noreply.github.com"

if git ls-remote --exit-code --heads "$remote" "$branch" >/dev/null 2>&1; then
    git fetch --quiet --depth=1 "$remote" "$branch"
    git checkout --quiet -B "$branch" FETCH_HEAD
else
    git checkout --quiet --orphan "$branch"
    git rm -rf --quiet --ignore-unmatch .
fi

cp "$tmp/coverage.json" coverage.json
git add coverage.json
if git diff --cached --quiet; then
    echo "publish_coverage_badge: $(cat coverage.json) is already on ${branch}, nothing to push"
    exit 0
fi
git commit --quiet -m "$msg"
git push --quiet "$remote" "$branch"
echo "publish_coverage_badge: pushed ${branch}: $msg"
