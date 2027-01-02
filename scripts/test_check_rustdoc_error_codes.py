"""Unit tests for Rustdoc compile_fail annotation parsing and fail-closed gates."""

from pathlib import Path
import unittest

from scripts.check_rustdoc_error_codes import check_examples, extract_examples_from_source


class RustdocErrorCodeTests(unittest.TestCase):
    def test_empty_example_stream_fails_closed(self) -> None:
        checked, failures = check_examples([])
        self.assertEqual(checked, 0)
        self.assertEqual(failures, ["no compile_fail Rustdoc examples were checked"])

    def test_bare_compile_fail_is_rejected_including_multi_space_indentation(self) -> None:
        for fence in (
            "```compile_fail",
            "  ```compile_fail",
            "   ```compile_fail",
            "```rust,compile_fail",
            "```compile_fail,edition2024",
        ):
            source = f"/// {fence}\n/// let x: u8 = \"bad\";\n///   ```\n"
            items = list(extract_examples_from_source(Path("sample.rs"), source))
            with self.subTest(fence):
                self.assertEqual(len(items), 1)
                self.assertEqual(items[0][2], "invalid")
                _, failures = check_examples(items)
                self.assertEqual(len(failures), 1)
                self.assertIn("bare compile_fail", failures[0])

    def test_error_code_and_message_annotations_parse(self) -> None:
        code_src = "///   ```compile_fail,E0308\n///   let x: u8 = true;\n///   ```\n"
        items = list(extract_examples_from_source(Path("code.rs"), code_src))
        self.assertEqual(items, [(Path("code.rs"), 1, "code", "E0308", ["  let x: u8 = true;"])])

        msg_attr_src = "/// ```compile_fail,msg=must begin with &mut self\n/// bad();\n/// ```\n"
        items = list(extract_examples_from_source(Path("msg.rs"), msg_attr_src))
        self.assertEqual(
            items,
            [(Path("msg.rs"), 1, "msg", "must begin with &mut self", ["bad();"])],
        )

        comment_src = (
            "/// ```compile_fail\n"
            "/// # // expected-error: must begin with &mut self\n"
            "/// bad();\n"
            "/// ```\n"
        )
        items = list(extract_examples_from_source(Path("comment.rs"), comment_src))
        self.assertEqual(
            items,
            [
                (
                    Path("comment.rs"),
                    1,
                    "msg",
                    "must begin with &mut self",
                    ["// expected-error: must begin with &mut self", "bad();"],
                )
            ],
        )

    def test_unclosed_or_ambiguous_compile_fail_is_rejected(self) -> None:
        for source in (
            "/// ```compile_fail,E0308\n/// let x: u8 = true;\n",
            "/// ```compile_fail,E0308,E0277\n/// let x: u8 = true;\n/// ```\n",
            "/// ```compile_fail,E0308,msg=mismatch\n/// let x: u8 = true;\n/// ```\n",
            "/// ```compile_fail,msg=\n/// let x: u8 = true;\n/// ```\n",
        ):
            items = list(extract_examples_from_source(Path("bad.rs"), source))
            with self.subTest(source):
                self.assertEqual(len(items), 1)
                self.assertEqual(items[0][2], "invalid")


if __name__ == "__main__":
    unittest.main()
