import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from benchmark_classic_build import build
from benchmark_pipeline_workspace import compare_outputs


class ClassicWorkspaceBuild(unittest.TestCase):
    def test_metadata_difference_still_compares_both_runtime_outputs(self):
        with TemporaryDirectory() as temp:
            trial = Path(temp)
            for directory in [trial / "java", trial / "rust/rust"]:
                directory.mkdir(parents=True)
                (directory / "dataflow.json").write_text('{"mir":{}}')
                (directory / "diagnostics.json").write_text("[]")
            builds = {side: {"runtime_dependencies_sha256": "same"} for side in ("java", "rust")}
            rows = [{"v": [{"insert": {"i": 1}}]}]
            with patch("benchmark_pipeline_workspace.observations", return_value=rows) as replay:
                with self.assertRaisesRegex(ValueError, "schema"):
                    compare_outputs(SimpleNamespace(require_matching_dataflow=True), trial, "rust",
                                    {"java": {"unused": True}, "rust": {"unused": False}}, builds, [])
            self.assertEqual([call.args[2] for call in replay.call_args_list], ["java", "rust"])
            result = json.loads((trial / "comparison.json").read_bytes())
            self.assertEqual(set(result["differences"]), {"schema"})
            self.assertTrue(result["runtime_output_equal"])

    def test_final_link_builds_every_generated_crate(self):
        for orphan in [False, True]:
            with self.subTest(orphan=orphan), TemporaryDirectory() as temp:
                root = Path(temp)
                project = root / "rust"
                project.mkdir()
                (project / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/*"]\nresolver = "2"\n')
                main = "feldera_pipe_sql_pipeline_main"
                names = [main, "input"]
                if orphan:
                    names.append("unused")
                for name in names:
                    package = project / "crates" / name
                    (package / "src").mkdir(parents=True)
                    manifest = f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n'
                    if name == main:
                        manifest += '[dependencies]\ninput = { path = "../input" }\n'
                        (package / "src/main.rs").write_text(
                            'fn main() { assert_eq!(include_bytes!("wiring.bin"), b"123"); input::step(); }'
                        )
                        (package / "src/wiring.bin").write_bytes(b"123")
                    else:
                        (package / "src/lib.rs").write_text("pub fn step() {}")
                    (package / "Cargo.toml").write_text(manifest)
                _, receipt = build(None, root, root / "cache", root / "linked", "dev",
                                   bin_rustc_args=["-Cdebuginfo=0"])
                calls = json.loads((root / "cargo-timing.json").read_bytes())
                self.assertEqual([call["command"][1] for call in calls],
                                 ["rustc", "build"] if orphan else ["rustc"])
                if orphan:
                    self.assertIn("unused", calls[1]["command"])
                    self.assertNotIn("--workspace", calls[1]["command"])
                self.assertEqual(receipt["generated_crates"], len(names))
                self.assertEqual(receipt["generated_library_targets"], len(names) - 1)
                sizes = [p.stat().st_size for p in project.glob("crates/*/src/*.rs")]
                self.assertEqual(receipt["source_sizes"], {
                    "rust_files": len(sizes), "rust_bytes": sum(sizes),
                    "largest_rust_file_bytes": max(sizes), "wiring_bytes": 3,
                })
                self.assertTrue(Path(receipt["executable"]).is_file())
