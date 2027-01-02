import re
import tempfile
import unittest
from pathlib import Path

from scripts.check_published_docs import validate


class PublishedDocumentationValidation(unittest.TestCase):
    def test_repository_and_crate_readme_links_resolve_locally(self) -> None:
        root = Path(__file__).resolve().parent.parent
        readmes = [root / "README.md", *sorted((root / "crates").glob("*/README.md"))]
        local_targets = 0
        for path in readmes:
            readme = path.read_text(encoding="utf-8")
            for target in re.findall(r"\]\(([^)#]+)", readme):
                if target.startswith(("https://", "http://", "mailto:")):
                    continue
                local_targets += 1
                self.assertTrue((path.parent / target).is_file(), f"{path}: {target}")
        self.assertGreater(local_targets, 0)

    def test_rejects_empty_site_directory(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            site = Path(directory)
            self.assertEqual(validate(site), [f"{site}: no HTML documents found"])

    def test_accepts_existing_local_file_and_fragment(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            site = Path(directory)
            guide = site / "guide"
            guide.mkdir()
            (site / "index.html").write_text(
                '<a href="guide/">Guide</a>', encoding="utf-8"
            )
            (guide / "index.html").write_text(
                '<h1 id="contract">Contract</h1><a name="named-anchor"></a>',
                encoding="utf-8",
            )
            (guide / "page.html").write_text(
                '<a href="index.html#contract">Contract</a>'
                '<a href="index.html#named-anchor">Named</a>',
                encoding="utf-8",
            )

            self.assertEqual(validate(site), [])

    def test_rejects_missing_local_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            site = Path(directory)
            site.mkdir(exist_ok=True)
            (site / "index.html").write_text(
                '<a href="missing/">Missing</a>', encoding="utf-8"
            )

            self.assertEqual(validate(site), ["index.html: missing/"])

    def test_rejects_missing_guide_and_cross_rustdoc_fragments(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            site = Path(directory)
            guide = site / "guide"
            rustdoc = site / "behavior"
            guide.mkdir()
            rustdoc.mkdir()
            (site / "index.html").write_text("", encoding="utf-8")
            (guide / "index.html").write_text(
                '<a href="page.html#absent">Missing</a>'
                '<a href="../behavior/struct.Actor.html#method.missing">Missing API</a>',
                encoding="utf-8",
            )
            (guide / "page.html").write_text(
                '<h1 id="present">Present</h1>', encoding="utf-8"
            )
            (rustdoc / "struct.Actor.html").write_text(
                '<section id="method.present"></section>', encoding="utf-8"
            )

            self.assertEqual(
                validate(site),
                [
                    "guide/index.html: page.html#absent (missing fragment)",
                    "guide/index.html: ../behavior/struct.Actor.html#method.missing (missing fragment)",
                ],
            )

    def test_follows_rustdoc_meta_refresh_redirects_and_source_line_ranges(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            site = Path(directory)
            (site / "behavior/inner").mkdir(parents=True)
            (site / "src/behavior").mkdir(parents=True)
            (site / "index.html").write_text(
                '<a href="behavior/inner/trait.Port.html#tymethod.call">Port</a>'
                '<a href="src/behavior/lib.rs.html#10-12">Source</a>',
                encoding="utf-8",
            )
            (site / "behavior/inner/trait.Port.html").write_text(
                '<meta http-equiv="refresh" content="0;URL=../../behavior/trait.Port.html">',
                encoding="utf-8",
            )
            (site / "behavior/trait.Port.html").write_text(
                '<section id="tymethod.call"></section>',
                encoding="utf-8",
            )
            (site / "src/behavior/lib.rs.html").write_text(
                '<a id="10"></a><a id="11"></a><a id="12"></a>',
                encoding="utf-8",
            )

            self.assertEqual(validate(site), [])


if __name__ == "__main__":
    unittest.main()
