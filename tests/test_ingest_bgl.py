import tempfile
import unittest
from pathlib import Path

from scripts.ingest_bgl import batch_identifier, read_lines


class ReadLinesTests(unittest.TestCase):
    def test_reads_bounded_lines_and_preserves_line_numbers(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "sample.log"
            source.write_bytes(b"first\r\nsecond\nthird")

            first, offset, next_line, eof = read_lines(source, 0, 1, 2)
            second, final_offset, final_line, final_eof = read_lines(
                source, offset, next_line, 2
            )

        self.assertEqual(first, [(1, "first"), (2, "second")])
        self.assertFalse(eof)
        self.assertEqual(second, [(3, "third")])
        self.assertEqual(final_line, 4)
        self.assertEqual(final_offset, len(b"first\r\nsecond\nthird"))
        self.assertTrue(final_eof)

    def test_empty_source_returns_no_records_and_eof(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "empty.log"
            source.touch()

            records, offset, next_line, eof = read_lines(source, 0, 1, 10)

        self.assertEqual(records, [])
        self.assertEqual(offset, 0)
        self.assertEqual(next_line, 1)
        self.assertTrue(eof)

    def test_invalid_utf8_fails_with_source_line_number(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "invalid.log"
            source.write_bytes(b"valid\n\xff\n")

            with self.assertRaisesRegex(ValueError, "line 2"):
                read_lines(source, 0, 1, 2)

    def test_batch_identifier_is_repeatable_and_range_specific(self):
        first = batch_identifier("bgl", 1, 10)

        self.assertEqual(first, batch_identifier("bgl", 1, 10))
        self.assertNotEqual(first, batch_identifier("bgl", 11, 20))
