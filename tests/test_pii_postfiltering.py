import os
import tempfile
import unittest
from pathlib import Path

import zstandard as zstd

from utils.pii_postfiltering import process_file


class PostfilterOutputTests(unittest.TestCase):
    def test_preserves_input_when_output_is_the_same_file(self):
        record = b'{"name":"EMAIL_ADDRESS"}\n'
        samples = {
            "sample.jsonl": record,
            "sample.jsonl.zst": zstd.ZstdCompressor().compress(record),
        }
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp, "eng_Latn", "pii_extracted")
            folder.mkdir(parents=True)
            for filename, original in samples.items():
                with self.subTest(filename=filename):
                    source = folder / filename
                    source.write_bytes(original)
                    with self.assertRaisesRegex(ValueError, "same file"):
                        process_file(str(source))
                    self.assertEqual(source.read_bytes(), original)

    def test_rejects_output_linked_to_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp, "eng_Latn", "pii_todo", "sample.jsonl")
            output = Path(tmp, "eng_Latn", "pii", "sample.jsonl")
            source.parent.mkdir(parents=True)
            output.parent.mkdir(parents=True)
            original = b'{"name":"EMAIL_ADDRESS"}\n'
            source.write_bytes(original)
            os.link(source, output)
            with self.assertRaisesRegex(ValueError, "same file"):
                process_file(str(source))
            self.assertEqual(source.read_bytes(), original)
