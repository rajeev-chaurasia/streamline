#!/usr/bin/env python3
"""Computes each evidence phase's summary from its raw files, and checks
that committed summaries and manifests still match.

    python3 script/validate_evidence.py summarize evidence/parity-load
    python3 script/validate_evidence.py check evidence/*/

Written apart from the Java that produced the files, with the standard
library only. Percentiles are nearest rank over every recorded sample, with
no interpolation, so anyone can reproduce them with a sort and an index.
"""
import csv
import gzip
import hashlib
import io
import json
import math
import os
import sys
from collections import Counter

WARMUP_S = 10
# Lag may hold at most this many seconds of offered load and still count
# as keeping up; checkpoints every two seconds put about that much in flight.
LAG_BOUND_S = 5
CATEGORIES = ("executor", "checkpoint", "kafka")
RUNS_PER_CATEGORY = 10
# What each fault kind must leave in the system's own records to count as
# having landed on live work.
PROOF = {
    "spark-executor-kill": [("executors_removed", 1), ("failed_tasks", 1)],
    "flink-taskmanager-kill": [("restarts_after_injection", 1)],
    "flink-jobmanager-kill": [("restarts_after_injection", 1)],
    "taskmanager-kill-in-checkpoint": [("restarts_after_injection", 1), ("failed_checkpoints_after_injection", 1)],
    "checkpoint-storage-cutoff": [("restarts_after_injection", 1), ("failed_checkpoints_after_injection", 1)],
    "kafka-broker-kill": [("leader_or_isr_changes", 1)],
    "kafka-broker-isolation": [("leader_or_isr_changes", 1)],
    "kraft-controller-kill": [("controller_changes", 1)],
}
AGG_FIELDS = ("event_count", "value_sum", "value_min", "value_max", "v2_count")


def rank(sorted_values, p):
    """Nearest-rank percentile of an already sorted list."""
    if not sorted_values:
        return None
    return sorted_values[max(1, math.ceil(p / 100 * len(sorted_values))) - 1]


def hist_rank(hist, p):
    """Nearest-rank percentile of {value: count}, without expanding it."""
    total = sum(hist.values())
    if total == 0:
        return None
    target = max(1, math.ceil(p / 100 * total))
    seen = 0
    for value in sorted(hist):
        seen += hist[value]
        if seen >= target:
            return value
    raise AssertionError("unreachable")


def open_text(path):
    if path.endswith(".gz"):
        return io.TextIOWrapper(gzip.open(path), encoding="utf-8")
    return open(path, encoding="utf-8")


def rows(path):
    with open_text(path) as f:
        return list(csv.DictReader(f))


def find(dirpath, name):
    """The raw file by name, compressed or not; None when absent."""
    for candidate in (name, name + ".gz"):
        p = os.path.join(dirpath, candidate)
        if os.path.exists(p):
            return p
    return None


def load_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def aggs(path):
    out = {}
    for r in rows(path):
        key = (int(r["category"]), int(r["window_start_ms"]))
        if key in out:
            raise ValueError(f"{path}: window {key} appears twice")
        out[key] = tuple(int(r[f]) for f in AGG_FIELDS)
    return out


def divergence(sources):
    """Windows where any source lacks the window or disagrees with the expectation."""
    keys = set()
    for s in sources.values():
        keys |= set(s)
    expected = sources["expected"]
    bad = []
    for k in sorted(keys):
        if any(s.get(k) != expected.get(k) or k not in expected for s in sources.values()):
            bad.append(k)
    return bad


def parity(d):
    names = {"expected": "expected_aggs.csv", "stream": "stream_aggs.csv", "batch": "batch_aggs.csv",
             "sql": "sql_aggs.csv"}
    paths = {k: find(d, v) for k, v in names.items()}
    if not paths["expected"]:
        return None
    sources = {k: aggs(p) for k, p in paths.items() if p}
    out = {"windows": {k: len(v) for k, v in sources.items()},
           "sources_compared": sorted(sources),
           "divergent_windows": len(divergence(sources))}
    expected = load_json(os.path.join(d, "expected.json"))
    out["generator"] = expected
    tables = os.path.join(d, "tables.json")
    if os.path.exists(tables):
        t = load_json(tables)
        out["late"] = {"expected": expected["late"], "stream": t["events_late_rows"]}
        out["watermark_late"] = t["watermark_late_rows"]
        out["events_rows"] = t["events_rows"]
        out["events_duplicate_ids"] = t["events_duplicate_ids"]
    replay = os.path.join(d, "replay.json")
    if os.path.exists(replay):
        r = load_json(replay)
        out.setdefault("late", {})["batch"] = r["late"]
        out["replay_counts"] = r
    return out


def records(d):
    p = find(d, "offsets.csv")
    if not p:
        return None
    replayed = sum(int(r["end"]) - int(r["start"]) for r in rows(p))
    out = {"replayed": replayed}
    s = find(d, "producer_seconds.csv")
    if s:
        sec = rows(s)
        out["sent"] = sum(int(r["sent"]) for r in sec)
        out["acked"] = sum(int(r["acked"]) for r in sec)
        out["failed"] = sum(int(r["failed"]) for r in sec)
    return out


def rate(d):
    """Offered rate over full seconds after warmup, and whether the lag stayed bounded."""
    s = find(d, "producer_seconds.csv")
    if not s:
        return None
    sent = {int(r["second"]): int(r["sent"]) for r in rows(s) if int(r["sent"]) > 0}
    if len(sent) < WARMUP_S + 3:
        return {"seconds": len(sent), "note": "too short to measure a rate"}
    first, last = min(sent), max(sent)
    # The first and last seconds are partial; warmup lets producers settle.
    steady = sorted(sent[t] for t in range(first + WARMUP_S, last) if t in sent)
    out = {"producing_seconds": last - first + 1,
           "offered_per_second": {"min": steady[0], "median": rank(steady, 50), "max": steady[-1],
                                  "mean": round(sum(steady) / len(steady))}}
    lag_path = find(d, "lag.csv")
    if lag_path:
        lag = sorted((int(r["second"]), int(r["lag"])) for r in rows(lag_path))
        after = [v for t, v in lag if t >= first + WARMUP_S]
        bound = LAG_BOUND_S * out["offered_per_second"]["median"]
        out["lag"] = {"max_after_warmup": max(after) if after else None, "final": lag[-1][1] if lag else None,
                      "bound": bound, "samples": len(lag)}
        drained_at = next((t for t, v in lag if t > last and v == 0), None)
        out["lag"]["drained_seconds_after_last_send"] = None if drained_at is None else drained_at - last
        out["sustained"] = bool(after) and max(after) <= bound and lag[-1][1] == 0
    return out


def visibility(d):
    snaps = find(d, "snapshots.csv")
    vis = find(d, "visibility.csv")
    if not (snaps and vis):
        return None
    committed = {r["snapshot_id"]: int(r["committed_at_ms"]) for r in rows(snaps)}
    hist = Counter()
    with open_text(vis) as f:
        for r in csv.DictReader(f):
            hist[committed[r["snapshot_id"]] - int(r["produce_ms"])] += int(r["rows"])
    out = {"rows": sum(hist.values()), "append_snapshots": len({r["snapshot_id"] for r in rows(vis)})}
    for p in (50, 95, 99):
        out[f"p{p}_ms"] = hist_rank(hist, p)
    out["max_ms"] = max(hist) if hist else None
    out["min_ms"] = min(hist) if hist else None
    probe = find(d, "probe.csv")
    if probe:
        pr = rows(probe)
        delays = sorted(int(r["seen_ms"]) - int(r["produced_ms"]) for r in pr if r["seen_ms"])
        out["probe"] = {"markers": len(pr), "seen": len(delays), "p50_ms": rank(delays, 50),
                        "p95_ms": rank(delays, 95), "max_ms": delays[-1] if delays else None}
    return out


def recovery(d):
    p = os.path.join(d, "injections.jsonl")
    if not os.path.exists(p):
        return None
    with open(p, encoding="utf-8") as f:
        injections = [json.loads(line) for line in f if line.strip()]
    for i in injections:
        if "landed" not in i:
            raise ValueError(f"injection {i.get('run')} attempt {i.get('attempt')} has no landed field")
    chain_path = os.path.join(d, "chain.txt")
    chain = {}
    if os.path.exists(chain_path):
        with open(chain_path, encoding="utf-8") as f:
            chain = dict(kv.split("=", 1) for kv in f.read().split())
    counted = [i for i in injections if i["landed"]]
    missed = [i for i in injections if not i["landed"]]
    tamper = Counter()
    by_cat = {c: {"runs": 0, "recovery_s": []} for c in CATEGORIES}
    totals = Counter()
    problems = []
    for i in counted:
        run_dir = os.path.join(d, "runs", i["run"])
        proof = load_json(os.path.join(run_dir, "landing.json"))
        if proof.get("kind") != i["kind"]:
            problems.append(f"run {i['run']}: landing.json is for {proof.get('kind')}, not {i['kind']}")
        for key, minimum in PROOF[i["kind"]]:
            if proof.get("proof", {}).get(key, 0) < minimum:
                problems.append(f"run {i['run']}: {i['kind']} counted without {key} >= {minimum}")
        cat = by_cat[i["category"]]
        cat["runs"] += 1
        cat["recovery_s"].append((i["recovered_at_ms"] - i["injected_at_ms"]) / 1000)
        expected_parts = {(int(r["hour"]), int(r["bucket"])) for r in rows(os.path.join(run_dir, "expected_partitions.csv"))}
        found = rows(os.path.join(run_dir, "found_partitions.csv"))
        found_events = {(int(r["hour"]), int(r["bucket"])) for r in found if r["table"] == "events" and int(r["rows"]) > 0}
        missing = len(expected_parts - found_events)
        expected_aggs = aggs(os.path.join(run_dir, "expected_aggs.csv"))
        agg_hours = {w // 3_600_000 for _, w in expected_aggs}
        for table in ("agg_stream", "agg_batch"):
            hours = {int(r["hour"]) for r in found if r["table"] == table and int(r["rows"]) > 0}
            missing += len(agg_hours - hours)
        sources = {"expected": expected_aggs}
        for name in ("stream", "batch", "sql"):
            path = find(run_dir, f"{name}_aggs.csv")
            if path:
                sources[name] = aggs(path)
        if len(sources) < 4:
            problems.append(f"run {i['run']}: aggregates from {sorted(sources)} only")
        totals["missing_partitions"] += missing
        totals["divergent_windows"] += len(divergence(sources))
        rec = load_json(os.path.join(run_dir, "reconcile.json"))
        tamper_path = os.path.join(run_dir, "tamper.json")
        if os.path.exists(tamper_path):
            damage = load_json(tamper_path)
            tamper["expected_divergent_windows"] += damage["expected_divergent_windows"]
            tamper["reported_divergent_windows"] += rec["divergent_windows_before"]
            tamper["expected_missing_partitions"] += damage["expected_missing_partitions"]
            tamper["reported_missing_partitions"] += rec["missing_partitions_before"]
        totals["runs_repaired"] += 1 if rec["repair_rounds"] > 0 else 0
        totals["divergent_windows_before_reconcile"] += rec["divergent_windows_before"]
        totals["missing_partitions_before_reconcile"] += rec["missing_partitions_before"]
    # Only the full plan makes the per-category claim; a control is one run.
    for c in CATEGORIES if chain.get("plan", "full") == "full" else ():
        if by_cat[c]["runs"] != RUNS_PER_CATEGORY:
            problems.append(f"{by_cat[c]['runs']} counted {c} runs, not {RUNS_PER_CATEGORY}")
    if problems:
        raise ValueError("; ".join(problems))
    summary = {"counted_runs": len(counted), "missed_injections": len(missed),
               "missed_by_kind": dict(sorted(Counter(i["kind"] for i in missed).items())),
               "by_category": {}, **dict(sorted(totals.items()))}
    for c in CATEGORIES:
        s = sorted(by_cat[c]["recovery_s"])
        summary["by_category"][c] = {"runs": len(s), "kinds": dict(sorted(Counter(
            i["kind"] for i in counted if i["category"] == c).items())),
            "recovery_p50_s": rank(s, 50), "recovery_max_s": s[-1] if s else None}
    if chain:
        summary["chain"] = {k: chain[k] for k in ("plan", "reconcile", "flink_ha")}
    if tamper:
        summary["tamper"] = {k: tamper[k] for k in ("expected_divergent_windows", "reported_divergent_windows",
                                                     "expected_missing_partitions", "reported_missing_partitions")}
        summary["tamper"]["reported_exactly"] = (
            tamper["expected_divergent_windows"] == tamper["reported_divergent_windows"]
            and tamper["expected_missing_partitions"] == tamper["reported_missing_partitions"])
    return summary


def features(d):
    out = {}
    p = os.path.join(d, "pruning.json")
    if os.path.exists(p):
        m = load_json(p)
        out["pruning"] = {k: {f: m[k][f] for f in ("splits", "processed_rows", "physical_input_bytes")}
                          for k in ("full", "pruned")}
        out["pruning"]["rows_read_fraction"] = round(m["pruned"]["processed_rows"] / m["full"]["processed_rows"], 6)
    p = os.path.join(d, "compaction.json")
    if os.path.exists(p):
        out["compaction"] = load_json(p)
    p = os.path.join(d, "schema.json")
    if os.path.exists(p):
        m = load_json(p)
        by_version = {r["schema_version"]: r for r in m["rows_by_version"]}
        first, current = min(int(k) for k in m["snapshots_by_schema"]), m["current_schema_id"]
        out["schema_evolution"] = {
            "schemas": len(m["schemas"]),
            "commits_under_first_schema": m["snapshots_by_schema"].get(str(first), 0),
            "commits_under_current_schema": m["snapshots_by_schema"].get(str(current), 0),
            "v1_rows": by_version.get(1, {}).get("rows", 0),
            "v2_rows": by_version.get(2, {}).get("rows", 0),
            "v2_rows_with_new_column": by_version.get(2, {}).get("with_unit", 0)}
    return out or None


def summarize(d):
    s = {"phase": os.path.basename(os.path.normpath(d))}
    run = os.path.join(d, "run.json")
    if os.path.exists(run):
        s["run"] = load_json(run)
    for name, fn in (("records", records), ("parity", parity), ("rate", rate), ("visibility", visibility),
                     ("recovery", recovery), ("features", features)):
        v = fn(d)
        if v is not None:
            s[name] = v
    s["files"] = raw_files(d)
    return s


def raw_files(d):
    out = []
    for root, _, files in os.walk(d):
        for f in files:
            rel = os.path.relpath(os.path.join(root, f), d)
            if rel not in ("SHA256SUMS", "summary.json"):
                out.append(rel)
    return sorted(out)


def manifest(d):
    lines = []
    for rel in raw_files(d):
        with open(os.path.join(d, rel), "rb") as f:
            lines.append(f"{hashlib.sha256(f.read()).hexdigest()}  {rel}\n")
    return "".join(lines)


def render(summary):
    return json.dumps(summary, indent=2, sort_keys=False) + "\n"


def main(argv):
    if len(argv) < 3 or argv[1] not in ("summarize", "check"):
        print("usage: validate_evidence.py summarize|check DIR...", file=sys.stderr)
        return 2
    failed = False
    for d in argv[2:]:
        d = os.path.normpath(d)
        try:
            text = render(summarize(d))
        except (ValueError, KeyError, OSError) as e:
            print(f"{d}: {e}", file=sys.stderr)
            failed = True
            continue
        if argv[1] == "summarize":
            with open(os.path.join(d, "summary.json"), "w", encoding="utf-8") as f:
                f.write(text)
            with open(os.path.join(d, "SHA256SUMS"), "w", encoding="utf-8") as f:
                f.write(manifest(d))
            print(f"{d}: summarized")
            continue
        try:
            with open(os.path.join(d, "summary.json"), encoding="utf-8") as f:
                committed = f.read()
            with open(os.path.join(d, "SHA256SUMS"), encoding="utf-8") as f:
                sums = f.read()
        except OSError as e:
            print(f"{d}: {e}", file=sys.stderr)
            failed = True
            continue
        if committed != text:
            print(f"{d}: summary.json does not match its raw files", file=sys.stderr)
            failed = True
        elif sums != manifest(d):
            print(f"{d}: SHA256SUMS does not match the files", file=sys.stderr)
            failed = True
        else:
            print(f"{d}: ok")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
