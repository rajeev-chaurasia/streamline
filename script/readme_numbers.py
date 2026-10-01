#!/usr/bin/env python3
"""Renders the README's results table from evidence/*/summary.json.

    python3 script/readme_numbers.py          # rewrite the table
    python3 script/readme_numbers.py --check  # fail if the README is stale

No number in the README is typed by hand: every cell comes from a summary
the validator recomputed from raw files.
"""
import glob
import json
import os
import sys

START = "<!-- results:start -->"
END = "<!-- results:end -->"


def ms(v):
    return "n/a" if v is None else f"{v / 1000:.2f} s"


def parity_row(s):
    cells = []
    r = s.get("records", {})
    p = s.get("parity", {})
    if r:
        cells.append(f"{r['replayed']:,} Kafka records replayed")
    if p:
        sources = ", ".join(p["sources_compared"])
        cells.append(f"{p['windows']['expected']:,} windows compared across {sources}: "
                     f"**{p['divergent_windows']} divergent**")
        if "late" in p:
            late = p["late"]
            cells.append("late events " + ", ".join(f"{k} {late[k]:,}" for k in sorted(late)))
        if "watermark_late" in p:
            cells.append(f"{p['watermark_late']:,} dropped by the watermark")
    rt = s.get("rate", {})
    if "offered_per_second" in rt:
        o = rt["offered_per_second"]
        line = f"offered {o['median']:,} events/s median (min {o['min']:,}) over {rt['producing_seconds']} s"
        if "lag" in rt:
            line += (f"; lag peaked at {rt['lag']['max_after_warmup']:,} records against a bound of "
                     f"{rt['lag']['bound']:,}, " + ("**sustained**" if rt["sustained"] else "**not sustained**"))
        cells.append(line)
    v = s.get("visibility")
    if v:
        cells.append(f"event-to-Iceberg visibility over {v['rows']:,} rows: p50 {ms(v['p50_ms'])}, "
                     f"**p95 {ms(v['p95_ms'])}**, p99 {ms(v['p99_ms'])}")
        if "probe" in v:
            pr = v["probe"]
            cells.append(f"probe saw {pr['seen']} of {pr['markers']} markers, p95 {ms(pr['p95_ms'])}")
    return "; ".join(cells)


def recovery_control_row(r):
    c = r["chain"]
    kinds = ", ".join(f"{n} {k} run{'s' if n > 1 else ''}" for cat in r["by_category"].values()
                      for k, n in cat["kinds"].items())
    cells = [f"control: {kinds}, reconciliation {c['reconcile']}, Flink HA {c['flink_ha']}"]
    if "tamper" in r:
        t = r["tamper"]
        cells.append(f"tampered: validation reported {t['reported_divergent_windows']} of "
                     f"{t['expected_divergent_windows']} divergent windows and {t['reported_missing_partitions']} of "
                     f"{t['expected_missing_partitions']} missing partitions")
    else:
        cells.append(f"{r['divergent_windows_before_reconcile']} divergent windows and "
                     f"{r['missing_partitions_before_reconcile']} missing partitions found")
    cells.append(f"**{r['divergent_windows']} divergent windows, {r['missing_partitions']} missing partitions** left")
    return "; ".join(cells)


def recovery_row(s):
    r = s["recovery"]
    if r.get("chain", {}).get("plan", "full") != "full":
        return recovery_control_row(r)
    cats = ", ".join(f"{c} {r['by_category'][c]['runs']}" for c in r["by_category"])
    return (f"**{r['counted_runs']} recovery runs** with a fault confirmed landed ({cats}); "
            f"{r['missed_injections']} injections missed live work and were rerun; "
            f"after reconciliation **{r['missing_partitions']} missing partitions, "
            f"{r['divergent_windows']} divergent windows**; {r['runs_repaired']} runs needed a repair "
            f"({r['divergent_windows_before_reconcile']} divergent windows and "
            f"{r['missing_partitions_before_reconcile']} missing partitions before it)")


def features_row(s):
    f = s["features"]
    cells = []
    if "pruning" in f:
        p = f["pruning"]
        cells.append(f"a filter on one hour and one source read {p['pruned']['processed_rows']:,} of "
                     f"{p['full']['processed_rows']:,} rows in {p['pruned']['splits']} of {p['full']['splits']} splits")
    if "compaction" in f:
        c = f["compaction"]
        cells.append(f"compaction took events from {c['events']['files_before']:,} files to {c['events']['files_after']:,}")
    if "schema_evolution" in f:
        e = f["schema_evolution"]
        cells.append(f"schema evolved mid-stream: {e['v1_rows']:,} version 1 rows and {e['v2_rows']:,} version 2 rows, "
                     f"{e['v2_rows_with_new_column']:,} of them written with the new column, "
                     f"{e['commits_under_first_schema']:,} commits under the old schema and "
                     f"{e['commits_under_current_schema']:,} under the new")
    if "parity" in s:
        cells.append(f"{s['parity']['divergent_windows']} divergent windows after all of it")
    return "; ".join(cells)


def row(s):
    if "recovery" in s:
        return recovery_row(s)
    if "features" in s:
        return features_row(s)
    return parity_row(s)


def table():
    out = [START, "| Phase | Result |", "|---|---|"]
    for path in sorted(glob.glob("evidence/*/summary.json")):
        with open(path, encoding="utf-8") as f:
            s = json.load(f)
        out.append(f"| `{s['phase']}` | {row(s)} |")
    out.append("")
    out.append("Rendered by `python3 script/readme_numbers.py` from `evidence/*/summary.json`; CI fails if this "
               "table and the evidence disagree.")
    out.append(END)
    return "\n".join(out)


def main(argv):
    with open("README.md", encoding="utf-8") as f:
        readme = f.read()
    if START not in readme or END not in readme:
        print("README.md has no results markers", file=sys.stderr)
        return 1
    head, rest = readme.split(START, 1)
    _, tail = rest.split(END, 1)
    updated = head + table() + tail
    if "--check" in argv[1:]:
        if updated != readme:
            print("README.md results do not match the evidence; run script/readme_numbers.py", file=sys.stderr)
            return 1
        return 0
    with open("README.md", "w", encoding="utf-8") as f:
        f.write(updated)
    return 0


if __name__ == "__main__":
    os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    sys.exit(main(sys.argv))
