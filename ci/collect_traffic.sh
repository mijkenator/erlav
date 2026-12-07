#!/usr/bin/env bash
# Appends GitHub's last-14-days clone and view counts to traffic.csv on the
# `traffic` branch, creating the branch (no history from master) the first time.
# GitHub only keeps 14 days, so this has to run at least that often.
#
# Needs: GH_TOKEN with read access to the repository's traffic (the workflow's
# built-in GITHUB_TOKEN is not allowed to read it -- "Resource not accessible by
# integration"), GITHUB_REPOSITORY (owner/name), git, gh and python3.
#
# This REWRITES THE WORKING TREE (it checks out the traffic branch), so it is
# meant for a throwaway CI checkout, not a developer's clone.
set -euo pipefail

repo="${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is not set}"
remote="${1:-origin}"
branch=traffic
here="$(cd "$(dirname "$0")" && pwd)"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# Checking out the traffic branch replaces the whole working tree, ci/ included,
# so the merge script has to be copied out while it still exists. (Calling it
# from "$here" after the checkout failed on the first real run: No such file.)
cp "$here/traffic_merge.py" "$tmp/traffic_merge.py"

# Fetch both responses BEFORE touching git, and fail on any HTTP error: `gh api`
# exits non-zero on 4xx/5xx, so a missing or expired token stops the job here
# and the history is never rewritten.
gh api "repos/${repo}/traffic/clones" > "$tmp/clones.json"
gh api "repos/${repo}/traffic/views"  > "$tmp/views.json"

if git ls-remote --exit-code --heads "$remote" "$branch" >/dev/null 2>&1; then
    git fetch --quiet --depth=1 "$remote" "$branch"
    git checkout --quiet -B "$branch" FETCH_HEAD
else
    git checkout --quiet --orphan "$branch"
    git rm -rf --quiet --ignore-unmatch .
fi

existing=""
[ -f traffic.csv ] && existing=traffic.csv

# Merge into a temp file first: if the script fails, traffic.csv is untouched.
python3 "$tmp/traffic_merge.py" "$tmp/clones.json" "$tmp/views.json" $existing > "$tmp/traffic.csv"
cp "$tmp/traffic.csv" traffic.csv

git config user.name  >/dev/null 2>&1 || git config user.name  "github-actions[bot]"
git config user.email >/dev/null 2>&1 || git config user.email "41898282+github-actions[bot]@users.noreply.github.com"

git add traffic.csv
if git diff --cached --quiet; then
    echo "collect_traffic: no change, nothing to push"
    exit 0
fi

rows=$(($(wc -l < traffic.csv) - 1))
git commit --quiet -m "traffic: $rows days, through $(tail -n 1 traffic.csv | cut -d, -f1)"
git push --quiet "$remote" "$branch"
echo "collect_traffic: pushed $rows days"
