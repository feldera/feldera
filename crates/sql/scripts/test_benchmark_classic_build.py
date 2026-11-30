import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from benchmark_classic_build import build


class ClassicWorkspaceBuild(unittest.TestCase):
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
                        (package / "src/main.rs").write_text("fn main() { input::step(); }")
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
                self.assertTrue(Path(receipt["executable"]).is_file())
