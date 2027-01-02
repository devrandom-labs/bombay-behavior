"""Compile consumers and doctests against the contents of packaged crate archives."""

from __future__ import annotations

import json
import os
import pathlib
import re
import shutil
import subprocess
import tarfile
import tempfile
import tomllib


ROOT = pathlib.Path(__file__).resolve().parent.parent
PACKAGES = (
    "bombay-behavior-macros",
    "bombay-behavior",
    "bombay-behavior-actors",
)
CONVENTIONAL_BREAKING = re.compile(
    r"^[a-z]+(?:\([^)]+\))?!:|^(?:BREAKING CHANGE|BREAKING-CHANGE):",
    re.MULTILINE,
)


def parse_macro_line_from_cargo_toml(cargo_toml_text: str) -> str:
    """Extract the `major.minor` version line of `behavior-macros` from workspace Cargo.toml."""
    parsed = tomllib.loads(cargo_toml_text)
    ws_deps = parsed.get("workspace", {}).get("dependencies", {})
    macro_dep = ws_deps.get("behavior-macros")
    if isinstance(macro_dep, dict):
        raw_version = macro_dep.get("version", "")
    elif isinstance(macro_dep, str):
        raw_version = macro_dep
    else:
        raw_version = ""
    cleaned = raw_version.strip().lstrip("^~=")
    parts = cleaned.split(".")
    if len(parts) < 2 or not parts[0].isdigit() or not parts[1].isdigit():
        raise SystemExit(
            f"could not determine behavior-macros major.minor line from Cargo.toml ({raw_version!r})"
        )
    return f"{parts[0]}.{parts[1]}"


def latest_published_behavior_and_macro_line(root: pathlib.Path = ROOT) -> tuple[str, str]:
    """Discover the highest `bombay-behavior-v*` git tag and its compatible macro line."""
    tags_output = subprocess.check_output(
        ["git", "tag", "--list", "bombay-behavior-v*", "--sort=-version:refname"],
        cwd=root,
        text=True,
    )
    tags = [line.strip() for line in tags_output.splitlines() if line.strip()]
    if not tags:
        raise SystemExit("no `bombay-behavior-v*` git tags found; fetch tags before verifying")
    latest_tag = tags[0]
    behavior_version = latest_tag.removeprefix("bombay-behavior-v")
    tag_cargo_toml = subprocess.check_output(
        ["git", "show", f"{latest_tag}:Cargo.toml"],
        cwd=root,
        text=True,
    )
    macro_line = parse_macro_line_from_cargo_toml(tag_cargo_toml)
    return behavior_version, macro_line


def has_breaking_commit_messages(commit_messages: list[str]) -> bool:
    return any(
        CONVENTIONAL_BREAKING.search(message)
        for message in commit_messages
        if message.strip()
    )


def check_compatible_macro(metadata: dict, macros: pathlib.Path, line: str) -> None:
    """Exercise a compatible candidate, or retain the published compatible macro."""
    selected = [
        package for package in metadata["packages"]
        if package["name"] == "bombay-behavior-macros"
    ]
    if len(selected) != 1:
        raise SystemExit("published consumer has ambiguous macro owners")
    selected = selected[0]
    if not selected["version"].startswith(line + "."):
        raise SystemExit("published consumer escaped its compatible macro version line")
    candidate = tomllib.loads((macros / "Cargo.toml").read_text(encoding="utf-8"))["package"]
    selected_manifest = pathlib.Path(selected["manifest_path"]).resolve()
    candidate_manifest = (macros / "Cargo.toml").resolve()
    if candidate["version"].startswith(line + "."):
        if selected_manifest != candidate_manifest or selected["source"] is not None:
            raise SystemExit("published consumer did not exercise the compatible candidate")
    elif selected_manifest == candidate_manifest or selected["source"] != (
        "registry+https://github.com/rust-lang/crates.io-index"
    ):
        raise SystemExit("published consumer selected the incompatible candidate")
    print(
        f"Compatible{line} consumer resolves Macros{selected['version']} "
        f"from {selected['source'] or selected_manifest}",
        flush=True,
    )


def _pending_breaking_macro_bump(version: str, root: pathlib.Path = ROOT) -> str | None:
    """Return the next minor version when an already-tagged macro has breaking commits.

    Feature branches keep the already-published version in `Cargo.toml` until
    `release-plz` opens the release PR. If `bombay-behavior-macros-v<version>`
    is already tagged and a conventional breaking commit touches
    `crates/behavior-macros/` after that tag, `release-plz` will bump the minor
    line rather than publishing an incompatible patch on the old line. An
    untagged version (such as `0.18.1` or `0.19.1` on a release PR) never qualifies.
    """
    tag = f"bombay-behavior-macros-v{version}"
    tag_check = subprocess.run(
        ["git", "rev-parse", "-q", "--verify", f"refs/tags/{tag}"],
        cwd=root,
        capture_output=True,
        text=True,
    )
    if tag_check.returncode != 0:
        return None
    commits = subprocess.check_output(
        ["git", "log", "--format=%B%x00", f"{tag}..HEAD", "--", "crates/behavior-macros"],
        cwd=root,
        text=True,
    )
    if not has_breaking_commit_messages(commits.split("\x00")):
        return None
    major, minor, _ = (int(part) for part in version.split(".")[:3])
    return f"{major}.{minor + 1}.0"


def check_published_product(temporary: pathlib.Path, macros: pathlib.Path) -> None:
    """Preserve an existing inferred send with a handwritten insertion witness."""
    consumer = temporary / "published-product"
    environment = {**os.environ, "CARGO_TARGET_DIR": str(consumer / "target")}
    (consumer / "src").mkdir(parents=True)
    (consumer / "src/main.rs").write_text(
        (ROOT / "crates/behavior-macros/tests/fixtures/notices.rs").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    manifest = consumer / "Cargo.toml"
    manifest.write_text(
        '[package]\nname = "published-send-product"\nversion = "0.0.0"\n'
        'edition = "2024"\n\n[dependencies]\n'
        'behavior = { package = "bombay-behavior", version = "=0.28.0" }\n'
        'behavior-macros = { package = "bombay-behavior-macros", version = "0.15" }\n'
        '\n[patch.crates-io]\n'
        f'bombay-behavior-macros = {{ path = "{macros}" }}\n',
        encoding="utf-8",
    )
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--format-version", "1", "--manifest-path", str(manifest)],
            cwd=temporary,
            env=environment,
        )
    )
    owners = [
        package for package in metadata["packages"] if package["name"] == "bombay-behavior"
    ]
    if len(owners) != 1 or owners[0]["version"] != "0.28.0" or owners[0]["source"] != (
        "registry+https://github.com/rust-lang/crates.io-index"
    ):
        raise SystemExit("historical product did not select published Behavior0.28.0")
    check_compatible_macro(metadata, macros, "0.15")
    subprocess.run(
        ["cargo", "run", "--locked", "--manifest-path", str(manifest)],
        cwd=temporary,
        env=environment,
        check=True,
    )


def check_current_published_product(temporary: pathlib.Path, macros: pathlib.Path) -> None:
    """Exercise the latest published Behavior tag and its macro line against the candidate."""
    behavior_version, macro_line = latest_published_behavior_and_macro_line(ROOT)
    candidate_version = tomllib.loads((macros / "Cargo.toml").read_text(encoding="utf-8"))[
        "package"
    ]["version"]
    patched_macros = macros
    if candidate_version.startswith(macro_line + "."):
        next_minor = _pending_breaking_macro_bump(candidate_version, ROOT)
        if next_minor is not None:
            patched_macros = temporary / f"bombay-behavior-macros-{next_minor}"
            shutil.copytree(macros, patched_macros)
            manifest_text = (patched_macros / "Cargo.toml").read_text(encoding="utf-8")
            manifest_text, count = re.subn(
                r'^(version\s*=\s*)"[^"]+"',
                rf'\1"{next_minor}"',
                manifest_text,
                count=1,
                flags=re.MULTILINE,
            )
            if count != 1:
                raise SystemExit("could not stage pending breaking macro version")
            (patched_macros / "Cargo.toml").write_text(manifest_text, encoding="utf-8")

    consumer = temporary / "current-published-product"
    environment = {**os.environ, "CARGO_TARGET_DIR": str(consumer / "target")}
    (consumer / "src").mkdir(parents=True)
    (consumer / "src/main.rs").write_text(
        "use behavior::SendEffects;\n\n"
        "#[derive(behavior_macros::Sends)]\n"
        "struct Notices<Invoices, Receipts> {\n"
        "    invoices: Invoices,\n"
        "    receipts: Receipts,\n"
        "}\n\n"
        "type ReplyProtocol = behavior::MessageProtocol<behavior::MailAddr, u64>;\n\n"
        "struct Counter(u64);\n\n"
        "#[behavior::behavior(\n"
        "    addr = behavior::MailAddr,\n"
        "    message = u64,\n"
        "    sends = { replies: Vec<behavior::Delivery<ReplyProtocol>> },\n"
        ")]\n"
        "impl Counter {\n"
        "    fn receive(\n"
        "        &mut self,\n"
        "        from: behavior::MailAddr,\n"
        "        message: u64,\n"
        "    ) -> behavior::BehaviorActed<Self> {\n"
        "        self.0 += message;\n"
        "        let reply = behavior::Delivery::new(behavior::Recipient::global(from), self.0);\n"
        "        Ok(behavior::Actions::cont().send_replies(reply))\n"
        "    }\n"
        "}\n\n"
        "fn main() {\n"
        "    let mut notices = Notices {\n"
        "        invoices: vec![7_u8],\n"
        "        receipts: vec![19_u32],\n"
        "    };\n"
        "    notices.send(13_u8);\n"
        "    notices.send(23_u32);\n"
        "    assert_eq!(notices.invoices, [7, 13]);\n"
        "    assert_eq!(notices.receipts, [19, 23]);\n"
        "    let mut counter = Counter(2);\n"
        "    let init = behavior::initialize(&mut counter).expect(\"counter initializes\");\n"
        "    assert!(init.creates.is_empty());\n"
        "}\n",
        encoding="utf-8",
    )
    manifest = consumer / "Cargo.toml"
    manifest.write_text(
        '[package]\nname = "current-published-product"\nversion = "0.0.0"\n'
        'edition = "2024"\n\n[dependencies]\n'
        f'behavior = {{ package = "bombay-behavior", version = "={behavior_version}" }}\n'
        f'behavior-macros = {{ package = "bombay-behavior-macros", version = "{macro_line}" }}\n'
        '\n[patch.crates-io]\n'
        f'bombay-behavior-macros = {{ path = "{patched_macros}" }}\n',
        encoding="utf-8",
    )
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--format-version", "1", "--manifest-path", str(manifest)],
            cwd=temporary,
            env=environment,
        )
    )
    owners = [
        package for package in metadata["packages"] if package["name"] == "bombay-behavior"
    ]
    if (
        len(owners) != 1
        or owners[0]["version"] != behavior_version
        or owners[0]["source"] != "registry+https://github.com/rust-lang/crates.io-index"
    ):
        raise SystemExit(
            f"current published product did not select published Behavior{behavior_version}"
        )
    check_compatible_macro(metadata, patched_macros, macro_line)
    subprocess.run(
        ["cargo", "check", "--locked", "--manifest-path", str(manifest)],
        cwd=temporary,
        env=environment,
        check=True,
    )
    subprocess.run(
        ["cargo", "run", "--locked", "--manifest-path", str(manifest)],
        cwd=temporary,
        env=environment,
        check=True,
    )


def check_packaged_sends(
    temporary: pathlib.Path,
    extracted: dict[str, pathlib.Path],
    versions: dict[str, str],
) -> None:
    """Exercise #[derive(Sends)] directly from the packaged candidate archives."""
    consumer = temporary / "packaged-sends"
    environment = {**os.environ, "CARGO_TARGET_DIR": str(consumer / "target")}
    (consumer / "src").mkdir(parents=True)
    (consumer / "src/main.rs").write_text(
        "use behavior::SendEffects;\n\n"
        "#[derive(behavior_macros::Sends)]\n"
        "struct Notices<Invoices, Receipts> {\n"
        "    invoices: Invoices,\n"
        "    receipts: Receipts,\n"
        "}\n\n"
        "fn main() {\n"
        "    let mut notices = Notices {\n"
        "        invoices: vec![7_u8],\n"
        "        receipts: vec![19_u32],\n"
        "    };\n"
        "    notices.send(13_u8);\n"
        "    notices.send(23_u32);\n"
        "    assert_eq!(notices.invoices, [7, 13]);\n"
        "    assert_eq!(notices.receipts, [19, 23]);\n"
        "}\n",
        encoding="utf-8",
    )
    manifest = consumer / "Cargo.toml"
    manifest.write_text(
        '[package]\nname = "packaged-sends"\nversion = "0.0.0"\n'
        'edition = "2024"\n\n[dependencies]\n'
        f'behavior = {{ package = "bombay-behavior", version = "={versions["bombay-behavior"]}" }}\n'
        f'behavior-macros = {{ package = "bombay-behavior-macros", version = "={versions["bombay-behavior-macros"]}" }}\n'
        '\n[patch.crates-io]\n'
        f'bombay-behavior = {{ path = "{extracted["bombay-behavior"]}" }}\n'
        f'bombay-behavior-macros = {{ path = "{extracted["bombay-behavior-macros"]}" }}\n',
        encoding="utf-8",
    )
    subprocess.run(
        ["cargo", "run", "--manifest-path", str(manifest)],
        cwd=temporary,
        env=environment,
        check=True,
    )


def check_packaged_doctests(
    temporary: pathlib.Path,
    extracted: dict[str, pathlib.Path],
) -> None:
    """Run `cargo test --doc` directly on the extracted `.crate` archives.

    Ensures no packaged crate references files outside its tarball (for example
    via `include_str!("../../../README.md")`).
    """
    environment = {**os.environ, "CARGO_TARGET_DIR": str(temporary / "doctest-target")}
    patch_args = [
        "--config",
        f'patch.crates-io.bombay-behavior-macros.path="{extracted["bombay-behavior-macros"]}"',
        "--config",
        f'patch.crates-io.bombay-behavior.path="{extracted["bombay-behavior"]}"',
        "--config",
        f'patch.crates-io.bombay-behavior-actors.path="{extracted["bombay-behavior-actors"]}"',
    ]
    for package in PACKAGES:
        subprocess.run(
            [
                "cargo",
                "test",
                "--doc",
                "--manifest-path",
                str(extracted[package] / "Cargo.toml"),
                *patch_args,
            ],
            cwd=temporary,
            env=environment,
            check=True,
        )


def main() -> None:
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--format-version", "1", "--no-deps"], cwd=ROOT
        )
    )
    versions = {
        package["name"]: package["version"] for package in metadata["packages"]
    }
    archive_dir = pathlib.Path(metadata["target_directory"]) / "package"
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    dependency_block = re.search(r"```toml\n(\[dependencies\][\s\S]*?)\n```", readme)
    if dependency_block is None:
        raise SystemExit("README has no installation dependency block")
    declared = tomllib.loads(dependency_block.group(1))["dependencies"]
    if set(declared) != set(PACKAGES[1:]):
        raise SystemExit("README dependencies differ from published consumer packages")
    for package in PACKAGES[1:]:
        if not versions[package].startswith(declared[package] + "."):
            raise SystemExit(f"README version does not select {package} archive")

    with tempfile.TemporaryDirectory(prefix="bombay-published-consumer-") as directory:
        temporary = pathlib.Path(directory)
        extracted = {}
        for package in PACKAGES:
            archive = archive_dir / f"{package}-{versions[package]}.crate"
            if not archive.is_file():
                raise SystemExit(f"missing packaged archive: {archive}")
            with tarfile.open(archive) as contents:
                contents.extractall(temporary, filter="data")
            extracted[package] = temporary / f"{package}-{versions[package]}"

        consumer = temporary / "consumer"
        environment = {**os.environ, "CARGO_TARGET_DIR": str(consumer / "target")}
        (consumer / "src").mkdir(parents=True)
        (consumer / "src" / "main.rs").write_text(
            (ROOT / "crates/behavior-macros/tests/fixtures/unrenamed-direct/src/lib.rs")
            .read_text(encoding="utf-8")
            + "\nfn main() {}\n",
            encoding="utf-8",
        )
        manifest = [
            '[package]',
            'name = "published-consumer"',
            'version = "0.0.0"',
            'edition = "2024"',
            '',
            '[dependencies]',
        ]
        manifest.extend(f'{package} = "{declared[package]}"' for package in PACKAGES[1:])
        manifest.extend(['', '[patch.crates-io]'])
        manifest.extend(
            f'{package} = {{ path = "../{extracted[package].name}" }}'
            for package in PACKAGES
        )
        (consumer / "Cargo.toml").write_text("\n".join(manifest) + "\n", encoding="utf-8")
        subprocess.run(
            ["cargo", "check", "--manifest-path", str(consumer / "Cargo.toml")],
            cwd=temporary,
            env=environment,
            check=True,
        )
        check_packaged_doctests(temporary, extracted)
        check_published_product(temporary, extracted["bombay-behavior-macros"])
        check_current_published_product(temporary, extracted["bombay-behavior-macros"])
        check_packaged_sends(temporary, extracted, versions)


if __name__ == "__main__":
    main()
