import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import yaml


REPO = Path(__file__).resolve().parents[1]


class JobRegenerationTest(unittest.TestCase):
    def test_rerun_preserves_running_job_and_only_submits_unstarted_job(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "env_variables.yaml").write_text(yaml.safe_dump({
                "LANGS": ["eng_Latn"], "PII_DIR": str(root / "output"),
                "PROJECT_ID": "test", "USER_NAME": "test", "DATASETS_DIR": tmp,
            }))
            (root / "sample.yaml").write_text(yaml.safe_dump({
                "sample": {"dataset_path": "sample", "directories": ["{lang}"]},
            }))
            splits = root / "generated_splits/sample/eng_Latn"
            splits.mkdir(parents=True)
            for i in range(2):
                (splits / f"eng_Latn_{i}.txt").write_text(f"/shard-{i}.jsonl.zst\n")

            generate = [sys.executable, REPO / "generate_jobs.py", "--yaml-config", "sample.yaml"]
            subprocess.run(generate, cwd=root, check=True)
            manifest = root / "generated_jobs/sample/sample_eng_Latn.jsonl"
            rows = [json.loads(line) for line in manifest.read_text().splitlines()]
            rows[0].update(status="RUNNING", job_id="12345_1")
            manifest.write_text("".join(json.dumps(row) + "\n" for row in rows))
            subprocess.run(generate, cwd=root, check=True)
            regenerated = [json.loads(line) for line in manifest.read_text().splitlines()]

            sbatch = root / "sbatch"
            sbatch.write_text(
                '#!/bin/sh\n'
                'printf "%s %s\\n" "$1" "$2" >> submitted-arrays\n'
                'echo "Submitted batch job 67890"\n'
            )
            sbatch.chmod(0o755)
            subprocess.run(
                [sys.executable, REPO / "submitter.py", "--shards-jsonl", manifest,
                 "--lang", "en", "--id-field", "id", "--job-limit", "2"],
                cwd=root, env={**os.environ, "PATH": f"{root}{os.pathsep}{os.environ['PATH']}"},
                check=True,
            )
            with self.subTest("tracking survives regeneration"):
                self.assertEqual(regenerated, rows)
            with self.subTest("only the unstarted job is submitted"):
                self.assertEqual((root / "submitted-arrays").read_text().splitlines(), ["--array 2"])
            with self.subTest("adding a split does not rebuild a tracked manifest"):
                tracked = manifest.read_bytes()
                (splits / "eng_Latn_2.txt").write_text("/shard-2.jsonl.zst\n")
                subprocess.run(generate, cwd=root, check=True)
                self.assertEqual(manifest.read_bytes(), tracked)
