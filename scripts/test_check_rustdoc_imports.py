"""Unit tests for Rustdoc and Markdown import-hygiene checks."""

from pathlib import Path
import tempfile
import unittest

from scripts.check_rustdoc_imports import check_repository, scan_markdown_text, scan_rust_source


class RustdocImportsTests(unittest.TestCase):
    def test_live_repository_passes(self) -> None:
        self.assertEqual(check_repository(), [])

    def test_rejects_use_and_pub_use_variants_including_inline_attributes(self) -> None:
        for line in (
            "use behavior::Actions;",
            "# use behavior::Actions;",
            "pub use behavior::Actions;",
            "pub(crate) use behavior::Actions;",
            "# pub use behavior::Actions;",
            "#[allow(unused_imports)] use behavior::Actions;",
            "# #[allow(unused_imports)] pub use behavior::Actions;",
            "#[cfg(test)] #[allow(dead_code)] use behavior::Actions;",
            "let _ = 1; use behavior::Actions;",
            "let _ = 1; #[allow(unused_imports)] use behavior::Actions;",
            "mod nested { pub use behavior::Actions; }",
        ):
            source = f"/// ```\n/// {line}\n/// ```\npub struct Item;\n"
            with self.subTest(line):
                self.assertTrue(scan_rust_source(source))

    def test_accepts_fully_qualified_examples_and_use_in_comments_or_strings(self) -> None:
        source = (
            "/// ```\n"
            "/// // We use fully qualified behavior paths.\n"
            '/// let label = "use behavior::Actions;";\n'
            "/// #[allow(unused_variables)]\n"
            "/// let _ = behavior::Actions::<behavior::MailAddr>::cont();\n"
            "/// ```\n"
            "#[doc(hidden)]\n"
            "pub struct Item; /**/\n"
        )
        self.assertEqual(scan_rust_source(source), [])

    def test_rejects_block_doc_comments_doc_attributes_and_tilde_fences(self) -> None:
        for source in (
            "/** ```\nuse behavior::Actions;\n``` */\npub struct A;\n",
            "/** Plain block doc comment. */\npub struct B;\n",
            "/*! Inner block doc comment. */\npub struct C;\n",
            '#[doc = "```\\nuse behavior::Actions;\\n```"]\npub struct D;\n',
            '#[cfg_attr(doctest, doc = "```\\nuse behavior::Actions;\\n```")]\npub struct E;\n',
            "/// ~~~\n/// let _ = 1;\n/// ~~~\npub struct F;\n",
        ):
            with self.subTest(source):
                self.assertTrue(scan_rust_source(source))

    def test_validates_include_str_doctest_target(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            good_md = root / "GOOD.md"
            good_md.write_text(
                "```rust\nlet _ = behavior::Actions::<behavior::MailAddr>::cont();\n```\n",
                encoding="utf-8",
            )
            bad_md = root / "BAD.md"
            bad_md.write_text(
                "```\n#[allow(unused_imports)] use behavior::Actions;\n```\n",
                encoding="utf-8",
            )
            rs_file = root / "lib.rs"

            self.assertEqual(
                scan_rust_source(
                    '#[cfg(doctest)]\n#[doc = include_str!("GOOD.md")]\nmod doc {}\n',
                    source_path=rs_file,
                ),
                [],
            )
            self.assertTrue(
                scan_rust_source(
                    '#[cfg(doctest)]\n#[doc = include_str!("BAD.md")]\nmod doc {}\n',
                    source_path=rs_file,
                )
            )
            self.assertTrue(
                scan_rust_source(
                    '#[cfg(doctest)]\n#[doc = include_str!("MISSING.md")]\nmod doc {}\n',
                    source_path=rs_file,
                )
            )

    def test_scans_markdown_rust_blocks_and_ignores_non_rust_fences(self) -> None:
        clean_md = (
            "```toml\n[dependencies]\nuse = \"0.1\"\n```\n"
            "```text\nuse the behavior fold\n```\n"
            "```rust,ignore\nlet _ = behavior::Actions::<behavior::MailAddr>::cont();\n```\n"
        )
        self.assertEqual(scan_markdown_text(clean_md), [])

        for bad_md in (
            "```rust\nuse behavior::Actions;\n```\n",
            "```rust,ignore\n#[allow(unused_imports)] pub use behavior::Actions;\n```\n",
            "~~~rust\nlet _ = 1;\n~~~\n",
        ):
            with self.subTest(bad_md):
                self.assertTrue(scan_markdown_text(bad_md))


if __name__ == "__main__":
    unittest.main()
