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
