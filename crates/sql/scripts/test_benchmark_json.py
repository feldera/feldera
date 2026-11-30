from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from benchmark_bound_gen2 import replay_diagnostic
from benchmark_json import compare_dataflow, compare_diagnostics


class BenchmarkReports(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.reference = Path(temp.name) / "java.json"
        self.candidate = Path(temp.name) / "rust.json"

    def test_reordered_objects_and_escaped_source_lines(self):
        self.reference.write_text(r'{"plans":{"v":{"x":["\"\\}["],"n":1e3}},"lines":["","𐀀"]}')
        self.candidate.write_text(r'{"lines":["","\ud800\udc00"],"plans":{"v":{"n":1e3,"x":["\"\\}["]}}}')
        compare_dataflow(self.reference, self.candidate)

    def test_report_rejects_changed_types_duplicates_missing_entries_and_trailing_bytes(self):
        self.reference.write_text('{"mir":{"r":[0.00,false]},"lines":[]}')
        for text in (
            '{"mir":{"r":[0.0,false]},"lines":[]}',
            '{"mir":{"r":[0.00,0]},"lines":[]}',
            '{"mir":{"r":[0.00,false],"r":[0.00,false]},"lines":[]}',
            '{"mir":{"r":[0.00,false]},"lines":[],"lines":[]}',
            '{"mir":{},"lines":[]}',
            '{"mir":{"r":[0.00,false]},"lines":{}}',
            '{"mir":{"r":[0.00,false]},"lines":[]}{}',
            '{"mir":{"r":[0.00,false]},"lines":[}',
        ):
            with self.subTest(text=text), self.assertRaises(ValueError):
                self.candidate.write_text(text)
                compare_dataflow(self.reference, self.candidate)

    def test_diagnostics_preserve_positions_counts_and_replay_normalization(self):
        raw = ('[{"warning":true,"error_type":"Unbounded state","start_line_number":0,'
               '"message":"trace may grow without bound; Join 12"}]')
        self.reference.write_text(raw)
        self.candidate.write_text(raw.replace('Join 12', 'Join'))
        compare_diagnostics(self.reference, self.candidate, replay_diagnostic)
        for content in (raw.replace('":0', '":1'), "[]"):
            with self.subTest(content=content), self.assertRaises(ValueError):
                self.candidate.write_text(content)
                compare_diagnostics(self.reference, self.candidate, replay_diagnostic)
        self.reference.write_bytes(b"")
        self.candidate.write_bytes(b"[]\n")
        compare_diagnostics(self.reference, self.candidate, replay_diagnostic)
