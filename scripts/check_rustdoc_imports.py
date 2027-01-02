"""Keep Rustdoc and Markdown Rust examples explicit about external dependencies."""

from __future__ import annotations

from pathlib import Path
import re
import sys


ROOT = Path(__file__).resolve().parents[1]
IMPORT = re.compile(
    r"(?:^|[;{}])\s*(?:#\s*)?(?:pub(?:\s*\([^)]*\))?\s+)?(?:::)?use\b"
)
RAW_STRING = re.compile(r"b?r(#*)\"")
CHAR_LITERAL = re.compile(r"b?'(?:\\.|[^'\\])'")
BACKTICK_FENCE = re.compile(r"^(`{3,})(.*)$")
TILDE_FENCE = re.compile(r"^~{3,}")
DOC_ASSIGNMENT = re.compile(r"(?<![\w-])doc\s*=")
INCLUDE_STR_DOC = re.compile(
    r'^\s*(?:cfg_attr\s*\([^,]+,\s*)?doc\s*=\s*include_str!\s*\(\s*"([^"\\]+)"\s*\)\s*\)?\s*$'
)
RUST_FENCE_TOKENS = frozenset(
    {
        "rust",
        "ignore",
        "no_run",
        "compile_fail",
        "should_panic",
        "edition2015",
        "edition2018",
        "edition2021",
        "edition2024",
    }
)


def _strip_line_strings_comments_and_attrs(code_line: str) -> str:
    """Strip string/char literals, `#[...]` attributes, and trailing `//` comments."""
    out: list[str] = []
    index = 0
    length = len(code_line)
    while index < length:
        if code_line.startswith("//", index):
            break
        if code_line.startswith("#[", index) or code_line.startswith("#![", index):
            open_bracket = code_line.find("[", index)
            depth = 1
            cursor = open_bracket + 1
            while cursor < length and depth > 0:
                if code_line[cursor] == '"':
                    cursor += 1
                    while cursor < length:
                        if code_line[cursor] == "\\":
                            cursor += 2
                        elif code_line[cursor] == '"':
                            cursor += 1
                            break
                        else:
                            cursor += 1
                    continue
                if code_line[cursor] == "[":
                    depth += 1
                elif code_line[cursor] == "]":
                    depth -= 1
                cursor += 1
            out.append(" ")
            index = cursor
            continue
        raw = RAW_STRING.match(code_line, index)
        if raw:
            closing = '"' + raw.group(1)
            end = code_line.find(closing, raw.end())
            out.append('""')
            index = length if end < 0 else end + len(closing)
            continue
        if code_line[index] == '"' or code_line.startswith('b"', index):
            cursor = index + (2 if code_line.startswith('b"', index) else 1)
            while cursor < length:
                if code_line[cursor] == "\\":
                    cursor += 2
                elif code_line[cursor] == '"':
                    cursor += 1
                    break
                else:
                    cursor += 1
            out.append('""')
            index = cursor
            continue
        char_lit = CHAR_LITERAL.match(code_line, index)
        if char_lit:
            out.append("'x'")
            index = char_lit.end()
            continue
        out.append(code_line[index])
        index += 1
    return "".join(out)


def _is_rust_fence(info: str, default_rust: bool) -> bool:
    tokens = [token for token in re.split(r"[\s,]+", info.strip()) if token]
    if not tokens:
        return default_rust
    first = tokens[0]
    if first in RUST_FENCE_TOKENS or (first.startswith("E") and first[1:].isdigit()):
        return True
    return any(token in ("rust", "compile_fail", "no_run", "should_panic") for token in tokens)


def _scan_doc_lines(
    lines: list[tuple[int, str]], label: str, *, default_rust: bool
) -> list[str]:
    violations: list[str] = []
    fence_marker: str | None = None
    in_rust_example = False

    for line_number, text in lines:
        stripped = text.strip()
        if TILDE_FENCE.match(stripped):
            violations.append(f"{label}:{line_number}: tilde code fences (`~~~`) are forbidden")
            continue

        fence_match = BACKTICK_FENCE.match(stripped)
        if fence_marker is None:
            if fence_match:
                fence_marker = fence_match.group(1)
                in_rust_example = _is_rust_fence(
                    fence_match.group(2), default_rust=default_rust
                )
        else:
            if stripped.startswith(fence_marker) and not stripped[len(fence_marker) :].strip():
                fence_marker = None
                in_rust_example = False
            elif in_rust_example:
                unhidden = stripped[2:].lstrip() if stripped.startswith("# ") else stripped
                cleaned = _strip_line_strings_comments_and_attrs(unhidden)
                if IMPORT.search(cleaned):
                    violations.append(
                        f"{label}:{line_number}: use fully qualified paths instead of `use`"
                    )

    return violations


def scan_markdown_text(text: str, label: str = "<markdown>") -> list[str]:
    numbered = list(enumerate(text.splitlines(), 1))
    return _scan_doc_lines(numbered, label, default_rust=False)


def scan_rust_source(
    source: str, label: str = "<rust>", source_path: Path | None = None
) -> list[str]:
    violations: list[str] = []
    doc_lines: list[tuple[int, str]] = []
    length = len(source)
    index = 0

    while index < length:
        if source.startswith("//", index):
            newline = source.find("\n", index)
            end = length if newline < 0 else newline
            comment = source[index:end]
            if (comment.startswith("///") and not comment.startswith("////")) or comment.startswith(
                "//!"
            ):
                line_no = source.count("\n", 0, index) + 1
                doc_lines.append((line_no, comment[3:]))
            index = length if newline < 0 else newline + 1
            continue

        if source.startswith("/*", index):
            line_no = source.count("\n", 0, index) + 1
            if (source.startswith("/**", index) and not source.startswith("/**/", index)) or source.startswith(
                "/*!", index
            ):
                violations.append(
                    f"{label}:{line_no}: block doc comments (`/**` / `/*!`) are forbidden; use `///` or `//!`"
                )
            depth = 1
            cursor = index + 2
            while cursor < length and depth > 0:
                if source.startswith("/*", cursor):
                    depth += 1
                    cursor += 2
                elif source.startswith("*/", cursor):
                    depth -= 1
                    cursor += 2
                else:
                    cursor += 1
            index = cursor
            continue

        raw = RAW_STRING.match(source, index)
        if raw:
            closing = '"' + raw.group(1)
            end = source.find(closing, raw.end())
            index = length if end < 0 else end + len(closing)
            continue

        if source[index] == '"' or source.startswith('b"', index):
            cursor = index + (2 if source.startswith('b"', index) else 1)
            while cursor < length:
                if source[cursor] == "\\":
                    cursor += 2
                elif source[cursor] == '"':
                    cursor += 1
                    break
                else:
                    cursor += 1
            index = cursor
            continue

        char_lit = CHAR_LITERAL.match(source, index)
        if char_lit:
            index = char_lit.end()
            continue

        if source.startswith("#[", index) or source.startswith("#![", index):
            line_no = source.count("\n", 0, index) + 1
            open_bracket = source.find("[", index)
            depth = 1
            cursor = open_bracket + 1
            while cursor < length and depth > 0:
                raw_attr = RAW_STRING.match(source, cursor)
                if raw_attr:
                    closing = '"' + raw_attr.group(1)
                    end = source.find(closing, raw_attr.end())
                    cursor = length if end < 0 else end + len(closing)
                    continue
                if source[cursor] == '"' or source.startswith('b"', cursor):
                    cursor += 2 if source.startswith('b"', cursor) else 1
                    while cursor < length:
                        if source[cursor] == "\\":
                            cursor += 2
                        elif source[cursor] == '"':
                            cursor += 1
                            break
                        else:
                            cursor += 1
                    continue
                if source[cursor] == "[":
                    depth += 1
                elif source[cursor] == "]":
                    depth -= 1
                cursor += 1

            attr_body = source[open_bracket + 1 : cursor - 1] if depth == 0 else source[open_bracket + 1 :]
            if DOC_ASSIGNMENT.search(attr_body):
                include_match = INCLUDE_STR_DOC.match(attr_body)
                if include_match is None:
                    violations.append(
                        f"{label}:{line_no}: `#[doc = ...]` attributes are forbidden; use `///`, `//!`, or verified `include_str!` markdown"
                    )
                elif source_path is not None:
                    included = (source_path.parent / include_match.group(1)).resolve()
                    if not included.is_file():
                        violations.append(
                            f"{label}:{line_no}: missing `include_str!` doc target {include_match.group(1)}"
                        )
                    else:
                        included_lines = list(
                            enumerate(included.read_text(encoding="utf-8").splitlines(), 1)
                        )
                        violations.extend(
                            _scan_doc_lines(
                                included_lines,
                                f"{label}:{line_no}({include_match.group(1)})",
                                default_rust=True,
                            )
                        )
            index = cursor
            continue

        index += 1

    violations.extend(_scan_doc_lines(doc_lines, label, default_rust=True))
    return violations


def check_repository(root: Path = ROOT) -> list[str]:
    violations: list[str] = []
    for path in sorted((root / "crates").rglob("*.rs")):
        if "target" in path.parts:
            continue
        rel = str(path.relative_to(root))
        violations.extend(
            scan_rust_source(path.read_text(encoding="utf-8"), label=rel, source_path=path)
        )

    markdown_files = [
        root / "README.md",
        *sorted((root / "crates").glob("*/README.md")),
        *sorted((root / "docs").rglob("*.md")),
    ]
    for path in markdown_files:
        if not path.is_file():
            continue
        rel = str(path.relative_to(root))
        violations.extend(scan_markdown_text(path.read_text(encoding="utf-8"), label=rel))

    return violations


def main() -> int:
    violations = check_repository(ROOT)
    if violations:
        print("Documentation examples must use fully qualified names and standard `///` fences:", file=sys.stderr)
        print("\n".join(violations), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
