"""Unit tests for release, lockfile, workflow, toolchain, and actor-mutation metadata checks."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from scripts.check_release_metadata import (
    NESTED_MANIFESTS,
    check_repository,
    sync_repository,
)


def _seed_valid_repo(root: Path) -> dict[str, str]:
    (root / "crates/behavior-macros").mkdir(parents=True)
    (root / "crates/actors/src/routing/circuit_breaker").mkdir(parents=True)
    (root / "crates/actors/src").mkdir(parents=True, exist_ok=True)
    (root / "crates/behavior-testkit/fuzz").mkdir(parents=True)
    (root / "tests/interpreter-contract").mkdir(parents=True)
    (root / "crates/behavior-macros/tests/fixtures").mkdir(parents=True)
    (root / ".github/workflows").mkdir(parents=True)
    (root / "mutants/actors").mkdir(parents=True)

    (root / "rust-toolchain.toml").write_text(
        '[toolchain]\nchannel = "1.99.0"\n', encoding="utf-8"
    )
    (root / "Cargo.toml").write_text(
        '[workspace.package]\nversion = "0.37.1"\nrust-version = "1.99.0"\n\n'
        '[workspace.dependencies]\n'
        'actors = { package = "bombay-behavior-actors", version = "0.37.1" }\n'
        'behavior = { package = "bombay-behavior", version = "0.37.1" }\n'
        'behavior-macros = { package = "bombay-behavior-macros", version = "0.18.0" }\n',
        encoding="utf-8",
    )
    (root / "crates/behavior-macros/Cargo.toml").write_text(
        '[package]\nname = "bombay-behavior-macros"\nversion = "0.18.0"\n',
        encoding="utf-8",
    )
    (root / "README.md").write_text(
        '# Bombay Behavior\n\n```toml\n[dependencies]\nbombay-behavior = "0.37"\nbombay-behavior-actors = "0.37"\n```\n',
        encoding="utf-8",
    )

    lock_content = (
        'version = 4\n'
        '[[package]]\nname = "bombay-behavior"\nversion = "0.37.1"\n'
        '[[package]]\nname = "bombay-behavior-actors"\nversion = "0.37.1"\n'
        '[[package]]\nname = "bombay-behavior-macros"\nversion = "0.18.0"\n'
    )
    for rel in (
        "Cargo.lock",
        "tests/interpreter-contract/Cargo.lock",
        "crates/behavior-macros/tests/fixtures/Cargo.lock",
        "crates/behavior-testkit/fuzz/Cargo.lock",
    ):
        (root / rel).write_text(lock_content, encoding="utf-8")

    (root / "crates/behavior-testkit/fuzz/Cargo.toml").write_text(
        '[[bin]]\nname = "first_target"\n[[bin]]\nname = "second_target"\n',
        encoding="utf-8",
    )
    (root / ".github/workflows/fuzz.yml").write_text(
        "jobs:\n  fuzz:\n    steps:\n"
        "      - uses: actions/checkout@11d5960a326750d5838078e36cf38b85af677262 # v4\n"
        "      - run: |\n          targets=(\n            first_target\n            second_target\n          )\n",
        encoding="utf-8",
    )
    (root / ".github/workflows/checks.yml").write_text(
        "jobs:\n"
        "  semver:\n    steps:\n"
        "      - uses: obi1kenobi/cargo-semver-checks-action@ca1782ea2c032f531b2c3fc696c447fa4962536d # v2\n"
        "        with:\n          rust-toolchain: 1.99.0\n"
        "  actor-mutation-campaigns:\n"
        "    strategy:\n      matrix:\n        campaign:\n          - circuit_breaker\n"
        "    steps:\n"
        "      - uses: actions/checkout@11d5960a326750d5838078e36cf38b85af677262 # v4\n",
        encoding="utf-8",
    )
    (root / ".github/workflows/release-plz.yml").write_text(
        "jobs:\n  release:\n    steps:\n"
        "      - uses: dtolnay/rust-toolchain@c45f46d541e3dc26a86abfd256b18729ac90892f # 1.99.0\n"
        '        with:\n          toolchain: "1.99.0"\n',
        encoding="utf-8",
    )
    (root / "flake.nix").write_text(
        '{\n  actorMutationCampaigns = {\n'
        '    circuit_breaker = "crates/actors/src/routing/circuit_breaker/**/*.rs";\n'
        '  };\n}\n',
        encoding="utf-8",
    )
    (root / "crates/actors/src/lib.rs").write_text("pub mod routing;\n", encoding="utf-8")
    (root / "crates/actors/src/routing/circuit_breaker/mod.rs").write_text("", encoding="utf-8")
    (root / "crates/actors/src/routing/circuit_breaker/partitioned.rs").write_text(
        "", encoding="utf-8"
    )
    (root / "mutants/actors/circuit_breaker.json").write_text("{}", encoding="utf-8")
    return {"crates/actors/src/lib.rs": "Crate root module wiring and re-exports."}


class ReleaseMetadataTests(unittest.TestCase):
    def test_live_repository_passes(self) -> None:
        self.assertEqual(check_repository(), [])

    def test_seeded_repository_passes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            exemptions = _seed_valid_repo(root)
            self.assertEqual(check_repository(root, exemptions=exemptions), [])

    def test_sync_repository_updates_readme_major_minor_and_nested_lockfiles(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            exemptions = _seed_valid_repo(root)
            (root / "Cargo.toml").write_text(
                '[workspace.package]\nversion = "0.38.0"\nrust-version = "1.99.0"\n\n'
                '[workspace.dependencies]\n'
                'actors = { package = "bombay-behavior-actors", version = "0.38.0" }\n'
                'behavior = { package = "bombay-behavior", version = "0.38.0" }\n'
                'behavior-macros = { package = "bombay-behavior-macros", version = "0.19.0" }\n',
                encoding="utf-8",
            )
            (root / "crates/behavior-macros/Cargo.toml").write_text(
                '[package]\nname = "bombay-behavior-macros"\nversion = "0.19.0"\n',
                encoding="utf-8",
            )
            bumped_lock = (
                'version = 4\n'
                '[[package]]\nname = "bombay-behavior"\nversion = "0.38.0"\n'
                '[[package]]\nname = "bombay-behavior-actors"\nversion = "0.38.0"\n'
                '[[package]]\nname = "bombay-behavior-macros"\nversion = "0.19.0"\n'
            )
            (root / "Cargo.lock").write_text(bumped_lock, encoding="utf-8")

            updated_manifests: list[str] = []

            def fake_cargo_update(repo_root: Path, rel_manifest: str) -> None:
                updated_manifests.append(rel_manifest)
                lock_path = (repo_root / rel_manifest).parent / "Cargo.lock"
                lock_path.write_text(bumped_lock, encoding="utf-8")

            # Before --sync, README and the 3 nested lockfiles are stale.
            self.assertTrue(check_repository(root, exemptions=exemptions))

            sync_repository(root, cargo_updater=fake_cargo_update)
            self.assertEqual(tuple(updated_manifests), NESTED_MANIFESTS)
            self.assertIn('bombay-behavior = "0.38"', (root / "README.md").read_text())
            self.assertIn(
                'bombay-behavior-actors = "0.38"', (root / "README.md").read_text()
            )
            self.assertEqual(check_repository(root, exemptions=exemptions), [])

    def test_detects_stale_nested_lockfile_and_readme_version(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            exemptions = _seed_valid_repo(root)
            (root / "crates/behavior-testkit/fuzz/Cargo.lock").write_text(
                'version = 4\n'
                '[[package]]\nname = "bombay-behavior"\nversion = "0.36.0"\n'
                '[[package]]\nname = "bombay-behavior-actors"\nversion = "0.37.1"\n'
                '[[package]]\nname = "bombay-behavior-macros"\nversion = "0.18.0"\n',
                encoding="utf-8",
            )
            (root / "README.md").write_text(
                '```toml\n[dependencies]\nbombay-behavior = "0.36"\nbombay-behavior-actors = "0.37"\n```\n',
                encoding="utf-8",
            )
            errors = check_repository(root, exemptions=exemptions)
            self.assertTrue(any("fuzz/Cargo.lock" in err for err in errors), errors)
            self.assertTrue(any("README.md" in err for err in errors), errors)

    def test_detects_fuzz_target_drift(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            exemptions = _seed_valid_repo(root)
            (root / "crates/behavior-testkit/fuzz/Cargo.toml").write_text(
                '[[bin]]\nname = "first_target"\n[[bin]]\nname = "second_target"\n[[bin]]\nname = "third_target"\n',
                encoding="utf-8",
            )
            errors = check_repository(root, exemptions=exemptions)
            self.assertTrue(any("third_target" in err for err in errors), errors)

    def test_detects_unpinned_quoted_and_flow_style_actions_and_missing_dtolnay_toolchain(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            exemptions = _seed_valid_repo(root)
            (root / ".github/workflows/release-plz.yml").write_text(
                "jobs:\n  release:\n    steps:\n"
                '      - uses: "actions/checkout@v4"\n'
                "      - uses: 'actions/upload-artifact@v4'\n"
                "      - { name: Flow checkout, uses: actions/checkout@v4 }\n"
                "      - uses: dtolnay/rust-toolchain@c45f46d541e3dc26a86abfd256b18729ac90892f\n"
                "      - run: echo done\n",
                encoding="utf-8",
            )
            errors = check_repository(root, exemptions=exemptions)
            unpinned = [err for err in errors if "unpinned action" in err]
            self.assertEqual(len(unpinned), 3, errors)
            self.assertTrue(any("dtolnay/rust-toolchain" in err for err in errors), errors)

    def test_detects_rust_toolchain_version_drift(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            exemptions = _seed_valid_repo(root)
            (root / "rust-toolchain.toml").write_text(
                '[toolchain]\nchannel = "1.98.0"\n', encoding="utf-8"
            )
            errors = check_repository(root, exemptions=exemptions)
            self.assertTrue(any("Rust version mismatch" in err for err in errors), errors)
            self.assertTrue(any("1.99.0" in err for err in errors), errors)

    def test_rejects_exempted_actor_file_containing_production_functions(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            exemptions = _seed_valid_repo(root)
            (root / "crates/actors/src/lib.rs").write_text(
                "pub fn sneak_in_logic(x: usize) -> usize { x + 1 }\n",
                encoding="utf-8",
            )
            errors = check_repository(root, exemptions=exemptions)
            self.assertTrue(
                any("defines executable production `fn` items" in err for err in errors),
                errors,
            )

    def test_detects_uncovered_actor_file_matrix_drift_and_orphan_baseline(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            exemptions = _seed_valid_repo(root)
            (root / "crates/actors/src/new_actor.rs").write_text("", encoding="utf-8")
            (root / "mutants/actors/orphan.json").write_text("{}", encoding="utf-8")
            (root / ".github/workflows/checks.yml").write_text(
                "jobs:\n"
                "  semver:\n    steps:\n"
                "      - uses: obi1kenobi/cargo-semver-checks-action@ca1782ea2c032f531b2c3fc696c447fa4962536d\n"
                "        with:\n          rust-toolchain: 1.99.0\n"
                "  actor-mutation-campaigns:\n"
                "    strategy:\n      matrix:\n        campaign: []\n",
                encoding="utf-8",
            )
            errors = check_repository(root, exemptions=exemptions)
            self.assertTrue(any("new_actor.rs" in err for err in errors), errors)
            self.assertTrue(any("orphan" in err for err in errors), errors)
            self.assertTrue(any("actor-mutation-campaigns" in err for err in errors), errors)


if __name__ == "__main__":
    unittest.main()
