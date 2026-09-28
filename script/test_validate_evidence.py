"""Shows the validator recomputes what it claims and fails when it should.

    python3 -m unittest discover -s script -p 'test_*.py'
"""
import gzip
import json
import os
import shutil
import tempfile
import unittest

import validate_evidence as v

HEAD = "category,window_start_ms,event_count,value_sum,value_min,value_max,v2_count\n"


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "wt", encoding="utf-8") as f:
        f.write(text)


def parity_phase(d, stream_override=None):
    windows = HEAD + "1,0,3,30,5,15,0\n1,60000,2,7,3,4,1\n"
    write(os.path.join(d, "expected_aggs.csv"), windows)
    write(os.path.join(d, "stream_aggs.csv.gz"), stream_override or windows)
    write(os.path.join(d, "batch_aggs.csv.gz"), windows)
    write(os.path.join(d, "sql_aggs.csv.gz"), windows)
    write(os.path.join(d, "expected.json"), json.dumps({"records": 8, "data": 7, "duplicates": 1, "late": 1,
                                                       "on_time": 6, "ticks": 1}))
    write(os.path.join(d, "offsets.csv"), "partition,start,end\n0,0,5\n1,10,13\n")
    # 13 seconds at 4 records a second, with partial first and last seconds.
    seconds = "second,sent,acked,failed\n100,1,1,0\n" + "".join(f"{t},4,4,0\n" for t in range(101, 113)) + "113,2,2,0\n"
    write(os.path.join(d, "producer_seconds.csv"), seconds)
    write(os.path.join(d, "lag.csv"), "second,end_offsets,committed_offsets,lag\n"
          + "".join(f"{t},{t},{t - 3},3\n" for t in range(100, 114)) + "114,50,50,0\n")
    write(os.path.join(d, "snapshots.csv"), "snapshot_id,sequence,committed_at_ms,operation,added_records,"
          "added_files,flink_checkpoint\n7,1,2000,append,6,2,1\n8,2,9000,replace,0,1,\n")
    # Visibilities 1000 x3, 1500 x1, 1900 x2: rank 3 of 6 is 1000, rank 6 is 1900.
    write(os.path.join(d, "visibility.csv.gz"), "snapshot_id,produce_ms,rows\n7,1000,3\n7,500,1\n7,100,2\n")
    write(os.path.join(d, "probe.csv"), "marker,produced_ms,seen_ms,snapshot_id\na,100,1300,7\nb,200,,\n")


class Percentiles(unittest.TestCase):
    def test_nearest_rank_matches_its_definition(self):
        values = list(range(1, 101))
        self.assertEqual(v.rank(values, 50), 50)
        self.assertEqual(v.rank(values, 95), 95)
        self.assertEqual(v.rank([7], 99), 7)

    def test_histogram_rank_equals_expanded_rank(self):
        hist = {10: 3, 20: 1, 30: 6}
        expanded = sorted(x for x, n in hist.items() for _ in range(n))
        for p in (1, 30, 40, 41, 50, 95, 100):
            self.assertEqual(v.hist_rank(hist, p), v.rank(expanded, p), p)


class Phases(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.phase = os.path.join(self.dir, "parity-load")

    def tearDown(self):
        shutil.rmtree(self.dir)

    def test_parity_load_numbers(self):
        parity_phase(self.phase)
        s = v.summarize(self.phase)
        self.assertEqual(s["records"]["replayed"], 8)
        self.assertEqual(s["records"]["acked"], 51)
        self.assertEqual(s["parity"]["divergent_windows"], 0)
        self.assertEqual(s["rate"]["offered_per_second"]["median"], 4)
        self.assertTrue(s["rate"]["sustained"])
        self.assertEqual(s["visibility"]["rows"], 6)
        self.assertEqual(s["visibility"]["p50_ms"], 1000)
        self.assertEqual(s["visibility"]["p95_ms"], 1900)
        self.assertEqual(s["visibility"]["probe"], {"markers": 2, "seen": 1, "p50_ms": 1200, "p95_ms": 1200,
                                                    "max_ms": 1200})

    def test_one_changed_field_is_one_divergent_window(self):
        parity_phase(self.phase, stream_override=HEAD + "1,0,3,31,5,15,0\n1,60000,2,7,3,4,1\n")
        self.assertEqual(v.summarize(self.phase)["parity"]["divergent_windows"], 1)

    def test_a_window_only_one_path_has_is_divergent(self):
        parity_phase(self.phase, stream_override=HEAD + "1,0,3,30,5,15,0\n1,60000,2,7,3,4,1\n2,0,1,1,1,1,0\n")
        self.assertEqual(v.summarize(self.phase)["parity"]["divergent_windows"], 1)

    def test_growing_lag_is_not_sustained(self):
        parity_phase(self.phase)
        write(os.path.join(self.phase, "lag.csv"), "second,end_offsets,committed_offsets,lag\n"
              + "".join(f"{t},0,0,{(t - 100) * 10}\n" for t in range(100, 115)))
        self.assertFalse(v.summarize(self.phase)["rate"]["sustained"])

    def test_check_catches_an_edited_raw_file(self):
        parity_phase(self.phase)
        self.assertEqual(v.main(["x", "summarize", self.phase]), 0)
        self.assertEqual(v.main(["x", "check", self.phase]), 0)
        write(os.path.join(self.phase, "probe.csv"), "marker,produced_ms,seen_ms,snapshot_id\na,100,1200,7\n")
        self.assertEqual(v.main(["x", "check", self.phase]), 1)

    def test_check_catches_an_edited_summary(self):
        parity_phase(self.phase)
        v.main(["x", "summarize", self.phase])
        path = os.path.join(self.phase, "summary.json")
        with open(path) as f:
            text = f.read().replace('"p95_ms": 1900', '"p95_ms": 1800')
        with open(path, "w") as f:
            f.write(text)
        self.assertEqual(v.main(["x", "check", self.phase]), 1)


def recovery_phase(d, runs):
    lines = []
    for n, (category, kind, landed, proof) in enumerate(runs):
        run = f"{n:02d}"
        lines.append(json.dumps({"run": run, "attempt": 1, "category": category, "kind": kind, "landed": landed,
                                 "injected_at_ms": 1000, "recovered_at_ms": 1000 + 1000 * (n % 7 + 1)}))
        if not landed:
            continue
        r = os.path.join(d, "runs", run)
        write(os.path.join(r, "landing.json"), json.dumps({"kind": kind, "proof": proof}))
        windows = HEAD + "1,0,3,30,5,15,0\n"
        for name in ("expected", "stream", "batch", "sql"):
            write(os.path.join(r, f"{name}_aggs.csv" + ("" if name == "expected" else ".gz")), windows)
        write(os.path.join(r, "expected_partitions.csv"), "hour,bucket,rows\n0,3,3\n")
        write(os.path.join(r, "found_partitions.csv"), "table,hour,bucket,rows\nevents,0,3,3\nagg_stream,0,,1\n"
              "agg_batch,0,,1\n")
        write(os.path.join(r, "reconcile.json"), json.dumps({"repair_rounds": 0, "divergent_windows_before": 0,
                                                            "missing_partitions_before": 0}))
    write(os.path.join(d, "injections.jsonl"), "\n".join(lines) + "\n")


FULL = ([("executor", "spark-executor-kill", True, {"executors_removed": 1, "failed_tasks": 2})] * 10
        + [("checkpoint", "flink-jobmanager-kill", True, {"restarts_after_injection": 1})] * 10
        + [("kafka", "kafka-broker-kill", True, {"leader_or_isr_changes": 4})] * 10)


class Recovery(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.dir)

    def test_thirty_landed_runs_count_and_misses_do_not(self):
        recovery_phase(self.dir, FULL + [("kafka", "kafka-broker-kill", False, {})])
        s = v.summarize(self.dir)["recovery"]
        self.assertEqual(s["counted_runs"], 30)
        self.assertEqual(s["missed_injections"], 1)
        self.assertEqual(s["missing_partitions"], 0)
        self.assertEqual(s["divergent_windows"], 0)

    def test_a_counted_run_without_its_proof_fails(self):
        runs = list(FULL)
        runs[3] = ("executor", "spark-executor-kill", True, {"executors_removed": 1, "failed_tasks": 0})
        recovery_phase(self.dir, runs)
        with self.assertRaisesRegex(ValueError, "failed_tasks"):
            v.summarize(self.dir)

    def test_a_short_category_fails(self):
        recovery_phase(self.dir, FULL[:29])
        with self.assertRaisesRegex(ValueError, "9 counted kafka runs"):
            v.summarize(self.dir)

    def test_a_lost_partition_is_counted(self):
        recovery_phase(self.dir, FULL)
        write(os.path.join(self.dir, "runs", "05", "found_partitions.csv"),
              "table,hour,bucket,rows\nagg_stream,0,,1\nagg_batch,0,,1\n")
        self.assertEqual(v.summarize(self.dir)["recovery"]["missing_partitions"], 1)

    def test_a_one_run_control_is_not_held_to_ten_per_category(self):
        recovery_phase(self.dir, FULL[10:11])
        write(os.path.join(self.dir, "chain.txt"), "name=nc plan=one:flink-jobmanager-kill seed=7 reconcile=off "
              "flink_ha=off smoke=0\n")
        s = v.summarize(self.dir)["recovery"]
        self.assertEqual(s["counted_runs"], 1)
        self.assertEqual(s["chain"], {"plan": "one:flink-jobmanager-kill", "reconcile": "off", "flink_ha": "off"})

    def test_a_full_plan_still_needs_ten_per_category(self):
        recovery_phase(self.dir, FULL[:29])
        write(os.path.join(self.dir, "chain.txt"), "name=r plan=full seed=7 reconcile=on flink_ha=on smoke=0\n")
        with self.assertRaisesRegex(ValueError, "9 counted kafka runs"):
            v.summarize(self.dir)

    def test_tamper_damage_is_compared_with_what_validation_reported(self):
        recovery_phase(self.dir, FULL[10:11])
        write(os.path.join(self.dir, "chain.txt"), "name=nc plan=one:flink-jobmanager-kill seed=7 reconcile=on "
              "flink_ha=on tamper=on smoke=0\n")
        r = os.path.join(self.dir, "runs", "00")
        write(os.path.join(r, "tamper.json"), json.dumps({"expected_divergent_windows": 4,
                                                          "expected_missing_partitions": 1}))
        write(os.path.join(r, "reconcile.json"), json.dumps({"repair_rounds": 1, "divergent_windows_before": 4,
                                                            "missing_partitions_before": 1}))
        t = v.summarize(self.dir)["recovery"]["tamper"]
        self.assertEqual(t, {"expected_divergent_windows": 4, "reported_divergent_windows": 4,
                             "expected_missing_partitions": 1, "reported_missing_partitions": 1,
                             "reported_exactly": True})
        write(os.path.join(r, "reconcile.json"), json.dumps({"repair_rounds": 1, "divergent_windows_before": 3,
                                                            "missing_partitions_before": 1}))
        self.assertFalse(v.summarize(self.dir)["recovery"]["tamper"]["reported_exactly"])


if __name__ == "__main__":
    unittest.main()
