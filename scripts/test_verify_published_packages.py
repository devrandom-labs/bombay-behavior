"""Unit tests for published-package verification helpers."""

from __future__ import annotations

from pathlib import Path
import subprocess
import tempfile
import unittest

from scripts.verify_published_packages import (
    has_breaking_commit_messages,
    latest_published_behavior_and_macro_line,
    parse_macro_line_from_cargo_toml,
)


class VerifyPublishedPackagesTests(unittest.TestCase):
    def test_parses_macro_line_from_workspace_manifest(self) -> None:
        manifest = (
            '[workspace.dependencies]\n'
            'behavior-macros = { package = "bombay-behavior-macros", version = "0.19.2" }\n'
        )
        self.assertEqual(parse_macro_line_from_cargo_toml(manifest), "0.19")

    def test_discovers_highest_tag_and_macro_line_dynamically(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
            subprocess.run(
                ["git", "config", "user.email", "test@example.com"], cwd=repo, check=True
            )
            subprocess.run(
                ["git", "config", "commit.gpgsign", "false"], cwd=repo, check=True
            )
            subprocess.run(
                ["git", "config", "tag.gpgSign", "false"], cwd=repo, check=True
            )

            for behavior_ver, macro_ver in (("0.37.1", "0.18.0"), ("0.38.0", "0.19.0")):
                (repo / "Cargo.toml").write_text(
                    f'[workspace.package]\nversion = "{behavior_ver}"\n\n'
                    f'[workspace.dependencies]\n'
                    f'behavior-macros = {{ package = "bombay-behavior-macros", version = "{macro_ver}" }}\n',
                    encoding="utf-8",
                )
                subprocess.run(["git", "add", "Cargo.toml"], cwd=repo, check=True)
                subprocess.run(
                    ["git", "commit", "-q", "-m", f"release {behavior_ver}"],
                    cwd=repo,
                    check=True,
                )
                subprocess.run(
                    ["git", "tag", f"bombay-behavior-v{behavior_ver}"],
                    cwd=repo,
                    check=True,
                )

            self.assertEqual(
                latest_published_behavior_and_macro_line(repo),
                ("0.38.0", "0.19"),
            )

    def test_breaking_commit_detection_accepts_standard_and_scoped_forms(self) -> None:
        for breaking in (
            "feat!: remove attribute",
            "refactor(actors)!: remove pool_worker",
            "fix: ordinary subject\n\nBREAKING CHANGE: macro output changed",
            "fix: ordinary subject\n\nBREAKING-CHANGE: macro output changed",
        ):
            with self.subTest(breaking):
                self.assertTrue(has_breaking_commit_messages([breaking]))

        for compatible in (
            "feat: add helper",
            "feat!(actors): invalid bang placement ignored by release-plz",
            "fix(macros): preserve span",
            "docs: mention !: in prose",
        ):
            with self.subTest(compatible):
                self.assertFalse(has_breaking_commit_messages([compatible]))


if __name__ == "__main__":
    unittest.main()
