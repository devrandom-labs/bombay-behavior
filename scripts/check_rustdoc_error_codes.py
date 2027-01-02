"""Check the compiler error or diagnostic message named by every Rustdoc compile_fail."""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import re
import subprocess
import sys
import tomllib


ROOT = Path(__file__).resolve().parents[1]
FENCE = re.compile(r"^(`{3,}|~{3,})(.*)$")
CODE_TOKEN = re.compile(r"^E\d{4}$")
EXPECTED_COMMENT = re.compile(r"^//\s*expected-error:\s*(.+?)\s*$")


def parse_compile_fail_expectation(
    info: str, raw_lines: list[str]
) -> tuple[str, str] | None:
    """Return `('code'|'msg'|'invalid', value)` if `info` is a `compile_fail` fence."""
    trimmed = info.strip()
    if not trimmed:
        return None

    msg_value: str | None = None
    prefix = trimmed
    if ",msg=" in trimmed:
        prefix, msg_part = trimmed.split(",msg=", 1)
        msg_value = msg_part.strip()
    elif trimmed.startswith("msg="):
        return None

    tokens = [token for token in re.split(r"[\s,]+", prefix) if token]
    if "compile_fail" not in tokens:
        return None

    codes = [token for token in tokens if CODE_TOKEN.match(token)]
    comment_expectations: list[str] = []
    for raw in raw_lines:
        stripped = raw.strip()
        if not stripped:
            continue
        if stripped.startswith("# "):
            candidate = stripped[2:].strip()
            matched = EXPECTED_COMMENT.match(candidate)
            if matched:
                comment_expectations.append(matched.group(1))
        break

    if len(codes) > 1:
        return ("invalid", "multiple error codes declared on compile_fail fence")
    if codes and (msg_value is not None or comment_expectations):
        return ("invalid", "compile_fail cannot declare both an E#### code and expected message")
    if msg_value is not None and comment_expectations:
        return ("invalid", "compile_fail cannot declare both ,msg= and expected-error comment")
    if codes:
        return ("code", codes[0])
    if msg_value is not None:
        if not msg_value:
            return ("invalid", "compile_fail,msg= requires a non-empty diagnostic substring")
        return ("msg", msg_value)
    if comment_expectations:
        return ("msg", comment_expectations[0])
    return (
        "invalid",
        "bare compile_fail requires ,E#### or ,msg=<substring> (or leading `# // expected-error: <substring>`)",
    )


def extract_examples_from_source(path: Path, text: str):
    """Yield `(path, start_line, kind, expected, body_lines)` for each compile_fail fence."""
    current: tuple[int, str, str, list[str]] | None = None
    for number, line in enumerate(text.splitlines(), 1):
        stripped = line.lstrip()
        if not stripped.startswith(("///", "//!")):
            if current is not None:
                start, _, info, raw_lines = current
                current = None
                expectation = parse_compile_fail_expectation(info, raw_lines)
                if expectation is not None:
                    yield path, start, "invalid", "unclosed compile_fail fence", []
            continue
        raw_doc = stripped[3:]
        fence_candidate = raw_doc.lstrip()
        content = raw_doc.removeprefix(" ")
        fence_match = FENCE.match(fence_candidate)
        if current is None:
            if fence_match:
                marker, info = fence_match.group(1), fence_match.group(2)
                current = (number, marker, info, [])
        else:
            start, marker, info, raw_lines = current
            if fence_candidate.startswith(marker) and not fence_candidate[len(marker) :].strip():
                current = None
                expectation = parse_compile_fail_expectation(info, raw_lines)
                if expectation is not None:
                    kind, expected = expectation
                    body = []
                    for raw in raw_lines:
                        trimmed = raw.lstrip()
                        if trimmed.startswith("# "):
                            body.append(trimmed[2:])
                        elif trimmed == "#":
                            body.append("")
                        else:
                            body.append(raw)
                    yield path, start, kind, expected, body
            else:
                raw_lines.append(content)

    if current is not None:
        start, _, info, raw_lines = current
        if parse_compile_fail_expectation(info, raw_lines) is not None:
            yield path, start, "invalid", "unclosed compile_fail fence", []


def examples(root: Path = ROOT):
    for path in sorted((root / "crates").rglob("*.rs")):
        if "target" in path.parts:
            continue
        yield from extract_examples_from_source(path, path.read_text(encoding="utf-8"))


def libraries():
    command = [
        "cargo", "build", "--locked", "--lib", "--message-format=json",
        "-p", "bombay-behavior", "-p", "bombay-behavior-actors",
    ]
    built = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
    if built.returncode:
        raise RuntimeError(f"cargo build failed:\n{built.stderr}")
    artifacts = {}
    for line in built.stdout.splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if item.get("reason") != "compiler-artifact":
            continue
        name = item.get("target", {}).get("name")
        if name in ("behavior", "behavior_actors"):
            artifact = next(
                (Path(file) for file in item["filenames"] if file.endswith(".rlib")),
                None,
            )
            if artifact is not None:
                artifacts[name] = artifact
    if set(artifacts) != {"behavior", "behavior_actors"}:
        raise RuntimeError("cargo did not report both behavior library artifacts")
    return artifacts


def check_examples(example_items, artifacts: dict[str, Path] | None = None, root: Path = ROOT) -> tuple[int, list[str]]:
    items = list(example_items)
    failures = []
    valid_items = []
    for path, line, kind, expected, body in items:
        rel = path.relative_to(root) if path.is_relative_to(root) else path
        if kind == "invalid":
            failures.append(f"{rel}:{line}: {expected}")
        else:
            valid_items.append((path, rel, line, kind, expected, body))

    if not items:
        return 0, ["no compile_fail Rustdoc examples were checked"]
    if failures:
        return len(valid_items), failures

    if artifacts is None:
        artifacts = libraries()
    dependency_dir = artifacts["behavior"].parent
    if dependency_dir.name != "deps":
        dependency_dir /= "deps"

    checked = 0
    with TemporaryDirectory(prefix="bombay-rustdoc-errors-") as temporary:
        probe = Path(temporary) / "probe.rs"
        for path, rel, line, kind, expected, body in valid_items:
            checked += 1
            probe.write_text(
                "#![allow(dead_code, unused_variables)]\nfn main() {\n"
                + "\n".join(body)
                + "\n}\n",
                encoding="utf-8",
            )
            command = [
                "rustc", "--edition=2024", "--crate-name=probe", "--emit=metadata",
                "--error-format=json", str(probe), "--out-dir", temporary,
                "-L", f"dependency={dependency_dir}",
                "--extern", f"behavior={artifacts['behavior']}",
                "--extern", f"behavior_actors={artifacts['behavior_actors']}",
            ]
            crate = root / "crates" / path.relative_to(root / "crates").parts[0]
            manifest = tomllib.loads((crate / "Cargo.toml").read_text(encoding="utf-8"))
            environment = os.environ.copy()
            environment["CARGO_MANIFEST_DIR"] = str(crate)
            environment["CARGO_PKG_NAME"] = manifest["package"]["name"]
            compiled = subprocess.run(
                command, capture_output=True, text=True, env=environment,
            )
            codes = []
            messages = []
            for diagnostic in compiled.stderr.splitlines():
                try:
                    item = json.loads(diagnostic)
                except json.JSONDecodeError:
                    continue
                if item.get("level") == "error":
                    if item.get("code"):
                        codes.append(item["code"]["code"])
                    if item.get("message"):
                        messages.append(item["message"])
            if compiled.returncode == 0:
                failures.append(f"{rel}:{line}: compiled unexpectedly without error")
            elif kind == "code" and expected not in codes:
                failures.append(f"{rel}:{line}: expected {expected}, got {codes}")
            elif kind == "msg" and not any(expected in message for message in messages):
                failures.append(
                    f"{rel}:{line}: expected message containing {expected!r}, got {messages}"
                )

    if checked == 0:
        failures.append("no compile_fail Rustdoc examples were checked")
    return checked, failures


def main() -> int:
    checked, failures = check_examples(examples())
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    print(f"Checked {checked} Rustdoc failure diagnostics")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
