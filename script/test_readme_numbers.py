"""Shows the README renderer handles every phase shape and catches a stale table."""
import json
import os
import shutil
import tempfile
import unittest

import readme_numbers as r
import validate_evidence as v
from test_validate_evidence import FULL, parity_phase, recovery_phase


class Render(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.cwd = os.getcwd()

    def tearDown(self):
        os.chdir(self.cwd)
        shutil.rmtree(self.dir)

    def test_every_phase_shape_renders_from_its_summary(self):
        parity_phase(os.path.join(self.dir, "parity-load"))
        recovery_phase(os.path.join(self.dir, "recovery"), FULL)
        parity = r.row(v.summarize(os.path.join(self.dir, "parity-load")))
        recovery = r.row(v.summarize(os.path.join(self.dir, "recovery")))
        self.assertIn("8 Kafka records replayed", parity)
        self.assertIn("**0 divergent**", parity)
        self.assertIn("**p95 1.90 s**", parity)
        self.assertIn("**30 recovery runs**", recovery)
        self.assertIn("**0 missing partitions, 0 divergent windows**", recovery)

    def test_a_features_phase_renders_its_features_and_parity(self):
        d = os.path.join(self.dir, "features")
        parity_phase(d)
        stats = {"splits": 40, "processed_rows": 1000, "physical_input_bytes": 9}
        with open(os.path.join(d, "pruning.json"), "w") as f:
            json.dump({"full": stats, "pruned": dict(stats, splits=2, processed_rows=30)}, f)
        with open(os.path.join(d, "compaction.json"), "w") as f:
            json.dump({"events": {"files_before": 120, "files_after": 8}}, f)
        with open(os.path.join(d, "schema.json"), "w") as f:
            json.dump({"current_schema_id": 1, "schemas": [{"id": 0}, {"id": 1}],
                       "snapshots_by_schema": {"0": 5, "1": 4},
                       "rows_by_version": [{"schema_version": 1, "rows": 6, "with_unit": 0},
                                           {"schema_version": 2, "rows": 3, "with_unit": 2}]}, f)
        features = r.row(v.summarize(d))
        self.assertIn("read 30 of 1,000 rows in 2 of 40 splits", features)
        self.assertIn("from 120 files to 8", features)
        self.assertIn("6 version 1 rows and 3 version 2 rows, 2 of them written with the new column", features)
        self.assertIn("5 commits under the old schema and 4 under the new", features)
        self.assertIn("0 divergent windows", features)

    def test_a_recovery_control_renders_as_a_control(self):
        d = os.path.join(self.dir, "nc-recovery-tamper")
        recovery_phase(d, FULL[10:11])
        with open(os.path.join(d, "chain.txt"), "w") as f:
            f.write("name=nc plan=one:flink-jobmanager-kill seed=7 reconcile=off flink_ha=on smoke=0\n")
        with open(os.path.join(d, "runs", "00", "tamper.json"), "w") as f:
            json.dump({"expected_divergent_windows": 0, "expected_missing_partitions": 0}, f)
        row = r.row(v.summarize(d))
        self.assertIn("1 flink-jobmanager-kill run, reconciliation off, Flink HA on", row)
        self.assertIn("tampered: validation reported 0 of 0 divergent windows and 0 of 0 missing partitions", row)
        self.assertIn("**0 divergent windows, 0 missing partitions** left", row)

    def test_check_fails_when_evidence_changes_after_rendering(self):
        os.chdir(self.dir)
        phase = os.path.join("evidence", "parity-load")
        parity_phase(phase)
        v.main(["x", "summarize", phase])
        with open("README.md", "w") as f:
            f.write(f"# t\n\n{r.START}\n{r.END}\n")
        self.assertEqual(r.main(["x"]), 0)
        self.assertEqual(r.main(["x", "--check"]), 0)
        with open(os.path.join(phase, "summary.json")) as f:
            s = json.load(f)
        s["visibility"]["p95_ms"] = 1
        with open(os.path.join(phase, "summary.json"), "w") as f:
            json.dump(s, f)
        self.assertEqual(r.main(["x", "--check"]), 1)


if __name__ == "__main__":
    unittest.main()
