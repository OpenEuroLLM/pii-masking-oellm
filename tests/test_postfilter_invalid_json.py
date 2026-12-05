import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import zstandard as zstd


SCRIPT = Path(__file__).resolve().parents[1] / "utils" / "pii_postfiltering.py"


class InvalidJsonTest(unittest.TestCase):
    def test_reports_skipped_lines_for_each_file_and_keeps_valid_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            inputs = Path(tmp, "eng_Latn", "pii_todo")
            inputs.mkdir(parents=True)
            records = b'{"id":1}\n{"id":2\n{"id":3}\n'
            plain = inputs / "plain.jsonl"
            compressed = inputs / "compressed.jsonl.zst"
            plain.write_bytes(records)
            compressed.write_bytes(zstd.ZstdCompressor().compress(records))
            (inputs / "clean.jsonl").write_bytes(b'\n{"id":4}\n')

            run = subprocess.run(
                [sys.executable, SCRIPT, "--input_dir", inputs],
                capture_output=True, text=True, check=True,
            )

            outputs = inputs.parent / "pii"
            plain_data = (outputs / plain.name).read_bytes()
            with (outputs / compressed.name).open("rb") as source:
                with zstd.ZstdDecompressor().stream_reader(source) as reader:
                    compressed_data = reader.read()
            for data in (plain_data, compressed_data):
                self.assertEqual([json.loads(line) for line in data.splitlines()],
                                 [{"id": 1}, {"id": 3}])
            self.assertCountEqual(run.stderr.splitlines(), [
                f"[WARN] {plain}: skipped 1 invalid JSON line",
                f"[WARN] {compressed}: skipped 1 invalid JSON line",
            ])
