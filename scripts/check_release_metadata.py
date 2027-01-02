#!/usr/bin/env python3
"""Enforce release, lockfile, fuzz, action-pin, toolchain, and actor-mutation invariants."""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import subprocess
import sys
import tomllib
from typing import Callable


ROOT = Path(__file__).resolve().parents[1]

NESTED_MANIFESTS = (
    "tests/interpreter-contract/Cargo.toml",
    "crates/behavior-macros/tests/fixtures/Cargo.toml",
    "crates/behavior-testkit/fuzz/Cargo.toml",
)

LOCKFILES = (
    "Cargo.lock",
    "tests/interpreter-contract/Cargo.lock",
    "crates/behavior-macros/tests/fixtures/Cargo.lock",
    "crates/behavior-testkit/fuzz/Cargo.lock",
)

# Only pure zero-mutant module-header, trait-definition, or `#[cfg(test)]` files
# may appear here. `_has_production_functions` rejects any exempted file that
# defines an executable production `fn` body.
ACTOR_MUTATION_EXEMPTIONS: dict[str, str] = {
    "crates/actors/src/discovery/mod.rs": "Pure discovery module re-exports with zero executable functions.",
    "crates/actors/src/lib.rs": "Crate-root module wiring, public re-exports, and crate README doctest anchor.",
    "crates/actors/src/routing/mod.rs": "Pure routing module re-exports and trait-bound doctests with zero executable functions.",
    "crates/actors/src/templates/mod.rs": "Pure template module declarations and re-exports with zero executable functions.",
}

PINNED_ACTION_REF = re.compile(
    r"^([A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+)@([0-9a-f]{40})$"
)
USES_KEY_VALUE = re.compile(
    r"""(?:^|[\s\-,{])['"]?uses['"]?\s*:\s*("[^"]*"|'[^']*'|[^,#}\]\s]+)""",
)
FLAKE_CAMPAIGNS_BLOCK = re.compile(
    r"actorMutationCampaigns\s*=\s*\{(.*?)\};", re.DOTALL
)
FLAKE_SHARDED_CAMPAIGNS_BLOCK = re.compile(
    r"shardedActorMutationCampaigns\s*=\s*\{(.*?)\};", re.DOTALL
)
FLAKE_CAMPAIGN_ENTRY = re.compile(
    r'^\s*([A-Za-z0-9_]+)\s*=\s*"([^"]+)"\s*;\s*$', re.MULTILINE
)
RAW_STRING = re.compile(r"b?r(#*)\"")
CHAR_LITERAL = re.compile(r"b?'(?:\\.|[^'\\])'")
FN_BODY_DECLARATION = re.compile(r"\bfn\s+[A-Za-z_][A-Za-z0-9_]*[^{;]*\{")


def _load_toml(path: Path) -> dict:
    return tomllib.loads(path.read_text(encoding="utf-8"))


def expand_braces(pattern: str) -> list[str]:
    """Expand single-level `{a,b}` glob alternatives into plain glob patterns."""
    match = re.search(r"\{([^{}]+)\}", pattern)
    if not match:
        return [pattern]
    prefix = pattern[: match.start()]
    suffix = match.end()
    tail = pattern[suffix:]
    expanded: list[str] = []
    for option in match.group(1).split(","):
        expanded.extend(expand_braces(prefix + option.strip() + tail))
    return expanded


def match_repo_glob(root: Path, pattern: str) -> set[str]:
    matched: set[str] = set()
    for subpattern in expand_braces(pattern):
        for path in root.glob(subpattern):
            if path.is_file() and "target" not in path.parts:
                matched.add(path.relative_to(root).as_posix())
    return matched


def parse_flake_actor_campaigns(flake_text: str) -> dict[str, str]:
    block = FLAKE_CAMPAIGNS_BLOCK.search(flake_text)
    if block is None:
        return {}
    return dict(FLAKE_CAMPAIGN_ENTRY.findall(block.group(1)))


def parse_flake_sharded_actor_campaigns(flake_text: str) -> dict[str, str]:
    block = FLAKE_SHARDED_CAMPAIGNS_BLOCK.search(flake_text)
    if block is None:
        return {}
    return dict(FLAKE_CAMPAIGN_ENTRY.findall(block.group(1)))


def parse_checks_actor_matrix(checks_text: str) -> list[str]:
    job_match = re.search(
        r"^  actor-mutation-campaigns:\n((?:    .*\n|\n)*)",
        checks_text,
        re.MULTILINE,
    )
    if job_match is None:
        return []
    body = job_match.group(1)
    inline = re.search(r"^\s*campaign:\s*\[([^\]]*)\]", body, re.MULTILINE)
    if inline is not None:
        return [
            item.strip().strip("'\"")
            for item in inline.group(1).split(",")
            if item.strip()
        ]
    block = re.search(
        r"^(\s*)campaign:\s*(?:#.*)?\n((?:\1  -\s+\S+.*\n)+)",
        body,
        re.MULTILINE,
    )
    if block is None:
        return []
    campaigns: list[str] = []
    for line in block.group(2).splitlines():
        item = re.match(r"^\s*-\s+(['\"]?)([A-Za-z0-9_]+)\1\s*(?:#.*)?$", line)
        if item:
            campaigns.append(item.group(2))
    return campaigns


def _strip_comments_and_strings(rust_source: str) -> str:
    """Return `rust_source` with comments and string/char literals blanked out."""
    out: list[str] = []
    index = 0
    length = len(rust_source)
    while index < length:
        if rust_source.startswith("//", index):
            newline = rust_source.find("\n", index)
            if newline < 0:
                break
            out.append("\n")
            index = newline + 1
            continue
        if rust_source.startswith("/*", index):
            depth = 1
            cursor = index + 2
            while cursor < length and depth > 0:
                if rust_source.startswith("/*", cursor):
                    depth += 1
                    cursor += 2
                elif rust_source.startswith("*/", cursor):
                    depth -= 1
                    cursor += 2
                else:
                    cursor += 1
            out.append(" ")
            index = cursor
            continue
        raw = RAW_STRING.match(rust_source, index)
        if raw:
            closing = '"' + raw.group(1)
            end = rust_source.find(closing, raw.end())
            out.append('""')
            index = length if end < 0 else end + len(closing)
            continue
        if rust_source[index] == '"' or rust_source.startswith('b"', index):
            cursor = index + (2 if rust_source.startswith('b"', index) else 1)
            while cursor < length:
                if rust_source[cursor] == "\\":
                    cursor += 2
                elif rust_source[cursor] == '"':
                    cursor += 1
                    break
                else:
                    cursor += 1
            out.append('""')
            index = cursor
            continue
        char_lit = CHAR_LITERAL.match(rust_source, index)
        if char_lit:
            out.append("'x'")
            index = char_lit.end()
            continue
        out.append(rust_source[index])
        index += 1
    return "".join(out)


def _is_test_only_actor_module(root: Path, rel_file: str) -> bool:
    if rel_file != "crates/actors/src/runtime_address.rs":
        return False
    lib_rs = root / "crates/actors/src/lib.rs"
    if not lib_rs.is_file():
        return False
    cleaned = _strip_comments_and_strings(lib_rs.read_text(encoding="utf-8"))
    return bool(re.search(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]\s*mod\s+runtime_address\s*;", cleaned))


def _has_production_functions(root: Path, rel_file: str) -> bool:
    """Whether `rel_file` defines any executable `fn ... {` body outside `#[cfg(test)]`."""
    if _is_test_only_actor_module(root, rel_file):
        return False
    cleaned = _strip_comments_and_strings((root / rel_file).read_text(encoding="utf-8"))
    if re.search(r"#!\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]", cleaned):
        return False
    # Strip trailing `#[cfg(test)] mod ... { ... }` blocks before checking for `fn ... {`.
    while match := re.search(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]\s*mod\s+\w+\s*\{", cleaned):
        depth = 1
        cursor = match.end()
        while cursor < len(cleaned) and depth > 0:
            if cleaned[cursor] == "{":
                depth += 1
            elif cleaned[cursor] == "}":
                depth -= 1
            cursor += 1
        cleaned = cleaned[: match.start()] + cleaned[cursor:]
    # Strip `fn(...) -> ...` function-pointer type annotations so `fn() -> T` in
    # struct/trait signatures is not mistaken for `fn name(...) {`.
    return bool(FN_BODY_DECLARATION.search(cleaned))


def _strip_yaml_comment(raw_line: str) -> str:
    """Strip an unquoted `# ...` comment from one YAML line."""
    quote: str | None = None
    for idx, ch in enumerate(raw_line):
        if quote is not None:
            if ch == quote:
                quote = None
        elif ch in ("'", '"'):
            quote = ch
        elif ch == "#" and (idx == 0 or raw_line[idx - 1].isspace()):
            return raw_line[:idx]
    return raw_line


def _check_workflows(root: Path, expected_rust: str) -> list[str]:
    errors: list[str] = []
    workflows_dir = root / ".github/workflows"
    workflow_files = sorted(workflows_dir.glob("*.yml")) + sorted(
        workflows_dir.glob("*.yaml")
    )
    if not workflow_files:
        return [".github/workflows: no workflow files found"]

    uses_count = 0
    rust_pins_found = 0

    for workflow in workflow_files:
        rel = workflow.relative_to(root).as_posix()
        lines = workflow.read_text(encoding="utf-8").splitlines()
        in_run_scalar_indent: int | None = None

        for index, raw_line in enumerate(lines):
            stripped = raw_line.lstrip()
            if not stripped or stripped.startswith("#"):
                continue
            indent = len(raw_line) - len(stripped)
            if in_run_scalar_indent is not None:
                if indent > in_run_scalar_indent:
                    continue
                in_run_scalar_indent = None

            uncommented = _strip_yaml_comment(raw_line)
            if re.match(r"^\s*(?:-\s+)?run:\s*[|>]", uncommented):
                in_run_scalar_indent = indent + (2 if stripped.startswith("- ") else 0)
                continue

            if re.search(r"""(?:^|[\s\-,{])['"]?uses['"]?\s*:\s*$""", uncommented):
                uses_count += 1
                errors.append(
                    f"{rel}:{index + 1}: bare `uses:` without inline 40-char SHA target"
                )
                continue

            for uses_match in USES_KEY_VALUE.finditer(uncommented):
                uses_count += 1
                raw_target = uses_match.group(1).strip()
                if (
                    len(raw_target) >= 2
                    and raw_target[0] == raw_target[-1]
                    and raw_target[0] in ("'", '"')
                ):
                    target = raw_target[1:-1].strip()
                else:
                    target = raw_target
                pinned = PINNED_ACTION_REF.match(target)
                if pinned is None:
                    errors.append(
                        f"{rel}:{index + 1}: unpinned action `{raw_target}` (require 40-char lowercase hex SHA)"
                    )
                elif pinned.group(1) == "dtolnay/rust-toolchain":
                    step_indent = indent + (2 if stripped.startswith("- ") else 0)
                    toolchain_value: str | None = None
                    inline_tc = re.search(
                        r"""toolchain\s*:\s*["']?([^"'#,}\s]+)["']?""", uncommented
                    )
                    if inline_tc:
                        toolchain_value = inline_tc.group(1)
                    else:
                        for follow in lines[index + 1 :]:
                            follow_stripped = follow.lstrip()
                            if not follow_stripped or follow_stripped.startswith("#"):
                                continue
                            f_indent = len(follow) - len(follow_stripped)
                            if f_indent < step_indent or (
                                f_indent == step_indent - 2
                                and follow_stripped.startswith("- ")
                            ):
                                break
                            tc_match = re.match(
                                r'^\s*toolchain:\s*["\']?([^"\'#\s]+)["\']?\s*(?:#.*)?$',
                                follow,
                            )
                            if tc_match:
                                toolchain_value = tc_match.group(1)
                                break
                    if toolchain_value is None:
                        errors.append(
                            f"{rel}:{index + 1}: SHA-pinned dtolnay/rust-toolchain must declare `with: toolchain: \"{expected_rust}\"`"
                        )
                    else:
                        rust_pins_found += 1
                        if toolchain_value != expected_rust:
                            errors.append(
                                f"{rel}:{index + 1}: dtolnay/rust-toolchain `{toolchain_value}` != `{expected_rust}`"
                            )

            semver_tc = re.match(
                r'^\s*rust-toolchain:\s*["\']?([^"\'#\s]+)["\']?\s*(?:#.*)?$',
                uncommented,
            )
            if semver_tc:
                rust_pins_found += 1
                if semver_tc.group(1) != expected_rust:
                    errors.append(
                        f"{rel}:{index + 1}: rust-toolchain `{semver_tc.group(1)}` != `{expected_rust}`"
                    )

    if uses_count == 0:
        errors.append(".github/workflows: found zero `uses:` directives")
    if rust_pins_found == 0:
        errors.append(".github/workflows: found zero workflow Rust toolchain pins")
    return errors


def check_repository(
    root: Path = ROOT,
    exemptions: dict[str, str] = ACTOR_MUTATION_EXEMPTIONS,
) -> list[str]:
    errors: list[str] = []

    cargo_toml = _load_toml(root / "Cargo.toml")
    workspace_pkg = cargo_toml["workspace"]["package"]
    workspace_version = workspace_pkg["version"]
    cargo_rust_version = workspace_pkg["rust-version"]
    macros_version = _load_toml(root / "crates/behavior-macros/Cargo.toml")["package"][
        "version"
    ]

    toolchain_channel = _load_toml(root / "rust-toolchain.toml")["toolchain"]["channel"]
    if toolchain_channel != cargo_rust_version:
        errors.append(
            f"Rust version mismatch: rust-toolchain.toml ({toolchain_channel}) != Cargo.toml ({cargo_rust_version})"
        )

    expected_versions = {
        "bombay-behavior": workspace_version,
        "bombay-behavior-actors": workspace_version,
        "bombay-behavior-macros": macros_version,
    }

    ws_deps = cargo_toml["workspace"]["dependencies"]
    for alias, pkg_name in (
        ("behavior", "bombay-behavior"),
        ("actors", "bombay-behavior-actors"),
        ("behavior-macros", "bombay-behavior-macros"),
    ):
        dep_version = ws_deps.get(alias, {}).get("version")
        if dep_version != expected_versions[pkg_name]:
            errors.append(
                f"Cargo.toml [workspace.dependencies.{alias}]: {dep_version!r} != {expected_versions[pkg_name]!r}"
            )

    readme_text = (root / "README.md").read_text(encoding="utf-8")
    dep_block = re.search(r"```toml\n(\[dependencies\][\s\S]*?)\n```", readme_text)
    if dep_block is None:
        errors.append("README.md: missing `[dependencies]` TOML block")
    else:
        declared = tomllib.loads(dep_block.group(1)).get("dependencies", {})
        expected_line = ".".join(workspace_version.split(".")[:2])
        for pkg_name in ("bombay-behavior", "bombay-behavior-actors"):
            if declared.get(pkg_name) != expected_line:
                errors.append(
                    f"README.md: {pkg_name} = {declared.get(pkg_name)!r}, expected {expected_line!r} for workspace {workspace_version}"
                )

    for rel_lock in LOCKFILES:
        lock_path = root / rel_lock
        if not lock_path.is_file():
            errors.append(f"{rel_lock}: missing lockfile")
            continue
        packages = _load_toml(lock_path).get("package", [])
        for pkg_name, exp_ver in expected_versions.items():
            versions = [p["version"] for p in packages if p.get("name") == pkg_name]
            if versions != [exp_ver]:
                errors.append(f"{rel_lock}: {pkg_name} versions {versions} != [{exp_ver!r}]")

    fuzz_manifest = _load_toml(root / "crates/behavior-testkit/fuzz/Cargo.toml")
    declared_bins = [entry["name"] for entry in fuzz_manifest.get("bin", [])]
    if len(declared_bins) != len(set(declared_bins)):
        errors.append("crates/behavior-testkit/fuzz/Cargo.toml: duplicate [[bin]] target names")

    fuzz_workflow = (root / ".github/workflows/fuzz.yml").read_text(encoding="utf-8")
    listed_match = re.search(r"targets=\(\s*(.*?)\)", fuzz_workflow, re.DOTALL)
    scheduled_bins = listed_match.group(1).split() if listed_match else []
    if len(scheduled_bins) != len(set(scheduled_bins)):
        errors.append(".github/workflows/fuzz.yml: duplicate scheduled target names")
    if sorted(declared_bins) != sorted(scheduled_bins):
        missing_in_ci = sorted(set(declared_bins) - set(scheduled_bins))
        extra_in_ci = sorted(set(scheduled_bins) - set(declared_bins))
        errors.append(
            f"fuzz targets out of sync (missing in fuzz.yml: {missing_in_ci}; extra in fuzz.yml: {extra_in_ci})"
        )

    errors.extend(_check_workflows(root, toolchain_channel))

    flake_text = (root / "flake.nix").read_text(encoding="utf-8")
    matrix_campaigns_map = parse_flake_actor_campaigns(flake_text)
    sharded_campaigns_map = parse_flake_sharded_actor_campaigns(flake_text)
    overlap_campaigns = set(matrix_campaigns_map) & set(sharded_campaigns_map)
    if overlap_campaigns:
        errors.append(
            f"flake.nix: duplicate campaign names across actorMutationCampaigns and shardedActorMutationCampaigns: {sorted(overlap_campaigns)}"
        )
    all_campaigns = {**matrix_campaigns_map, **sharded_campaigns_map}

    if not matrix_campaigns_map:
        errors.append("flake.nix: missing or empty `actorMutationCampaigns` attribute set")
    else:
        actor_files = {
            path.relative_to(root).as_posix()
            for path in (root / "crates/actors/src").rglob("*.rs")
            if "target" not in path.parts
        }
        owners_by_file: dict[str, list[str]] = {file: [] for file in actor_files}
        for campaign, pattern in sorted(all_campaigns.items()):
            matched = match_repo_glob(root, pattern)
            if not matched:
                errors.append(
                    f"flake.nix: actor campaign `{campaign}` glob `{pattern}` matched zero files"
                )
            for file in matched:
                owners_by_file.setdefault(file, []).append(campaign)

        for exempted, reason in sorted(exemptions.items()):
            if not reason.strip() or "\n" in reason.strip():
                errors.append(
                    f"ACTOR_MUTATION_EXEMPTIONS[{exempted!r}]: requires a non-empty single-line rationale"
                )
            if exempted not in actor_files:
                errors.append(
                    f"ACTOR_MUTATION_EXEMPTIONS[{exempted!r}]: file does not exist under crates/actors/src"
                )
            elif _has_production_functions(root, exempted):
                errors.append(
                    f"ACTOR_MUTATION_EXEMPTIONS[{exempted!r}]: defines executable production `fn` items; add it to an actor mutation campaign"
                )

        for file in sorted(actor_files):
            campaign_owners = owners_by_file.get(file, [])
            is_exempt = file in exemptions
            if not campaign_owners and not is_exempt:
                errors.append(
                    f"{file}: not covered by any actor mutation campaign glob or `ACTOR_MUTATION_EXEMPTIONS`"
                )
            elif len(campaign_owners) > 1:
                errors.append(
                    f"{file}: matched multiple actor mutation campaigns: {campaign_owners}"
                )
            elif campaign_owners and is_exempt:
                errors.append(
                    f"{file}: covered by campaign `{campaign_owners[0]}` AND listed in `ACTOR_MUTATION_EXEMPTIONS`"
                )

        checks_text = (root / ".github/workflows/checks.yml").read_text(encoding="utf-8")
        matrix_campaigns = parse_checks_actor_matrix(checks_text)
        if len(matrix_campaigns) != len(set(matrix_campaigns)):
            errors.append(
                ".github/workflows/checks.yml: duplicate entries in `actor-mutation-campaigns` matrix"
            )
        if set(matrix_campaigns) != set(matrix_campaigns_map):
            missing_matrix = sorted(set(matrix_campaigns_map) - set(matrix_campaigns))
            extra_matrix = sorted(set(matrix_campaigns) - set(matrix_campaigns_map))
            errors.append(
                f".github/workflows/checks.yml: `actor-mutation-campaigns` out of sync with flake.nix "
                f"(missing: {missing_matrix}; extra: {extra_matrix})"
            )

        for sharded_name in sorted(sharded_campaigns_map):
            baseline_ref = f"mutants/actors/{sharded_name}.json"
            if baseline_ref not in checks_text:
                errors.append(
                    f".github/workflows/checks.yml: sharded actor campaign `{sharded_name}` baseline `{baseline_ref}` is not verified in CI"
                )

        baselines_dir = root / "mutants/actors"
        baseline_names = (
            {path.stem for path in baselines_dir.glob("*.json")}
            if baselines_dir.is_dir()
            else set()
        )
        if baseline_names != set(all_campaigns):
            missing_json = sorted(set(all_campaigns) - baseline_names)
            orphan_json = sorted(baseline_names - set(all_campaigns))
            errors.append(
                f"mutants/actors/*.json out of sync with flake.nix "
                f"(missing baselines: {missing_json}; orphan baselines: {orphan_json})"
            )

    return errors


def sync_repository(
    root: Path = ROOT,
    cargo_updater: Callable[[Path, str], None] | None = None,
) -> None:
    cargo_toml = _load_toml(root / "Cargo.toml")
    workspace_version = cargo_toml["workspace"]["package"]["version"]
    major_minor = ".".join(workspace_version.split(".")[:2])

    readme_path = root / "README.md"
    readme_text = readme_path.read_text(encoding="utf-8")

    def _replace_dep_block(match: re.Match[str]) -> str:
        block = match.group(1)
        block = re.sub(
            r'^(bombay-behavior(?:-actors)?\s*=\s*)"[^"]+"',
            rf'\1"{major_minor}"',
            block,
            flags=re.MULTILINE,
        )
        return f"```toml\n{block}\n```"

    updated_readme, count = re.subn(
        r"```toml\n(\[dependencies\][\s\S]*?)\n```",
        _replace_dep_block,
        readme_text,
        count=1,
    )
    if count != 1:
        raise SystemExit("README.md has no `[dependencies]` TOML block to sync")
    if updated_readme != readme_text:
        readme_path.write_text(updated_readme, encoding="utf-8")

    def _default_updater(repo_root: Path, rel_manifest: str) -> None:
        subprocess.run(
            ["cargo", "update", "-w", "--manifest-path", str(repo_root / rel_manifest)],
            cwd=repo_root,
            check=True,
        )

    updater = cargo_updater or _default_updater
    for rel_manifest in NESTED_MANIFESTS:
        updater(root, rel_manifest)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sync",
        action="store_true",
        help="Sync README.md major.minor dependency pins and nested Cargo.lock files to workspace versions.",
    )
    args = parser.parse_args()

    if args.sync:
        sync_repository(ROOT)

    errors = check_repository(ROOT)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
