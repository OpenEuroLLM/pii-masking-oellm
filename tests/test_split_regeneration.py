import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml


REPO = Path(__file__).resolve().parents[1]


class SplitRegenerationTest(unittest.TestCase):
    def test_regrouping_keeps_each_shard_in_exactly_one_job(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            catalogue = root / "catalogue"
            shard_dir = catalogue / "sample" / "eng_Latn"
            shard_dir.mkdir(parents=True)
            expected = []
            for index in range(21):
                shard = shard_dir / f"shard-{index:02}.jsonl.zst"
                shard.touch()
                expected.append("/" + shard.relative_to(catalogue).as_posix())

            (root / "env_variables.yaml").write_text(yaml.safe_dump({
                "DATASETS_DIR": str(catalogue), "PII_DIR": str(root / "work"),
                "LANGS": ["eng_Latn"],
            }))
            config = {"dataset_path": "sample", "directories": ["{lang}"]}
            for group_size, job_count in [(10, 3), (20, 2)]:
                with self.subTest(group_size=group_size):
                    config["shard_count"] = group_size
                    (root / "sample.yaml").write_text(yaml.safe_dump({"sample": config}))
                    for script, args in [
                        ("generate_splits.py", ["--output-dir", "generated_splits"]),
                        ("generate_jobs.py", []),
                    ]:
                        subprocess.run(
                            [sys.executable, REPO / script, "--yaml-config", "sample.yaml", *args],
                            cwd=root, check=True, stdout=subprocess.DEVNULL,
                        )
                    jobs = root / "generated_jobs/sample/sample_eng_Latn.jsonl"
                    rows = [json.loads(line) for line in jobs.read_text().splitlines()]
                    actual = []
                    for row in rows:
                        actual.extend((root / row["path"]).read_text().splitlines())
                    self.assertCountEqual(actual, expected)
                    self.assertEqual(len(rows), job_count)
