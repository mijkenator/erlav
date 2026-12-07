#!/usr/bin/env python3
"""Merge GitHub traffic API responses into a per-day CSV history.

GitHub only reports the last 14 days of clones and views, so a daily job calls
this with the fresh responses and the CSV saved so far, and commits the result.

    traffic_merge.py CLONES.json VIEWS.json [EXISTING.csv]  >  traffic.csv

Columns: date,clones,clone_uniques,views,view_uniques  (UTC dates, ascending).

Rules, because every run sees the same days again:
  * a date seen before keeps its row; each number becomes max(old, new), so a
    value is never lowered (a day's counts only grow, and a partial or glitchy
    response must not overwrite a good one);
  * dates that have dropped out of the 14-day window are kept;
  * a number the API did not report for a date stays empty. The API omits a day
    with no traffic, and an empty cell says "not reported" rather than
    inventing a 0.

Exits non-zero, writing nothing, if a response is not the expected shape, so a
bad token or an error body can never wipe the history.
"""
import csv
import json
import sys

FIELDS = ["clones", "clone_uniques", "views", "view_uniques"]


def load_days(path, list_key):
    with open(path) as f:
        body = json.load(f)
    if not isinstance(body, dict) or not isinstance(body.get(list_key), list):
        raise SystemExit("%s: no '%s' list in the response: %.200s" % (path, list_key, json.dumps(body)))
    days = {}
    for item in body[list_key]:
        date = item["timestamp"][:10]
        days[date] = (int(item["count"]), int(item["uniques"]))
    return days


def load_existing(path):
    rows = {}
    if not path:
        return rows
    try:
        f = open(path, newline="")
    except FileNotFoundError:
        return rows
    with f:
        for row in csv.DictReader(f):
            rows[row["date"]] = {k: (int(row[k]) if row.get(k, "") != "" else None) for k in FIELDS}
    return rows


def merge(rows, clones, views):
    for date, (count, uniques) in clones.items():
        row = rows.setdefault(date, {k: None for k in FIELDS})
        row["clones"] = max_known(row["clones"], count)
        row["clone_uniques"] = max_known(row["clone_uniques"], uniques)
    for date, (count, uniques) in views.items():
        row = rows.setdefault(date, {k: None for k in FIELDS})
        row["views"] = max_known(row["views"], count)
        row["view_uniques"] = max_known(row["view_uniques"], uniques)
    return rows


def max_known(old, new):
    return new if old is None else max(old, new)


def main(argv):
    if len(argv) not in (3, 4):
        raise SystemExit(__doc__)
    clones = load_days(argv[1], "clones")
    views = load_days(argv[2], "views")
    rows = merge(load_existing(argv[3] if len(argv) == 4 else None), clones, views)
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(["date"] + FIELDS)
    for date in sorted(rows):
        out.writerow([date] + ["" if rows[date][k] is None else rows[date][k] for k in FIELDS])


if __name__ == "__main__":
    main(sys.argv)
