"""Reject required transitions and ownership transfers inside test assertions."""

from __future__ import annotations

import re
import sys
from pathlib import Path


ASSERTION = re.compile(r"(?:prop_|debug_)?assert(?:_eq|_ne|_matches)?!\s*([(\[{])")
DOC_FENCE = re.compile(r"^(`{3,}|~{3,})(.*)$")
RAW_STRING = re.compile(r"b?r(#*)\"")
CHAR_LITERAL = re.compile(r"b?'(?:\\.|[^'\\])'")
CLOSERS = {"(": ")", "[": "]", "{": "}"}
CONSUMING_METHOD = re.compile(
    r"\.(?:into_[A-Za-z_]+|into_iter|take|pop|next|insert|remove|"
    r"push|push_front|push_back|pop_front|pop_back|drain|extend|replace|swap_remove|"
    r"retain|clear|truncate|append|split_off|"
    r"transition|initialize|receive|on|accept|reject|offer_next_to_source|"
    r"interpret|settle)\s*(?:::\s*<[^()]*>\s*)?\("
)
# Free functions that take an actor or its emitted actions by value or by `&mut`.
OWNING_HELPER = re.compile(
    r"(?<![\w.:])(?:status|replies|operations|delivered|terminal|unexpected|"
    r"diagnosed_exits|phases)"
    r"\s*(?:::\s*<[^()]*>\s*)?\("
)
# Types whose by-value parameter makes a file-local helper an owning helper.
OWNED_TYPES = ("Acted", "Actions", "FixedSnapshot")
FUNCTION = re.compile(r"\bfn\s+(\w+)\s*")
ALIAS = re.compile(r"\btype\s+(\w+)\s*(?:<[^=;]*>)?\s*=\s*(?:\w+\s*::\s*)*(\w+)")
PARAMETER_PATTERN = re.compile(r"^.*?(?<!:):(?!:)", re.DOTALL)
VALUE_TYPE = re.compile(r"\s*(?:\w+\s*::\s*)*(\w+)")
MUTABLE_BORROW = re.compile(r"&\s*mut\b")
CALLEE = re.compile(r"(?:\w|>)\s*$")


def _skip_non_code(source: str, index: int) -> tuple[int, str, bool] | None:
    """Advance past a comment or string/char literal at `index`."""
    length = len(source)
    if source.startswith("//", index):
        newline = source.find("\n", index)
        return (length, "\n", True) if newline < 0 else (newline + 1, "\n", True)

    if source.startswith("/*", index):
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
        return cursor, " ", depth == 0

    raw = RAW_STRING.match(source, index)
    if raw:
        closing = '"' + raw.group(1)
        end = source.find(closing, raw.end())
        if end < 0:
            return length, '""', False
        return end + len(closing), '""', True

    if source[index] == '"' or source.startswith('b"', index):
        cursor = index + (2 if source.startswith('b"', index) else 1)
        while cursor < length:
            if source[cursor] == "\\":
                cursor += 2
            elif source[cursor] == '"':
                return cursor + 1, '""', True
            else:
                cursor += 1
        return length, '""', False

    char_lit = CHAR_LITERAL.match(source, index)
    if char_lit:
        return char_lit.end(), "'x'", True

    return None


def _rustdoc_example_blocks(source: str):
    """Yield `(line_numbers, combined_code)` for each Rustdoc fenced code block."""
    fence_marker: str | None = None
    in_rust = False
    line_numbers: list[int] = []
    code_lines: list[str] = []

    for number, line in enumerate(source.splitlines(), 1):
        stripped = line.lstrip()
        if not (
            (stripped.startswith("///") and not stripped.startswith("////"))
            or stripped.startswith("//!")
        ):
            if fence_marker is not None and in_rust and code_lines:
                yield line_numbers, "\n".join(code_lines)
            fence_marker = None
            in_rust = False
            line_numbers = []
            code_lines = []
            continue

        doc_text = stripped[3:].lstrip()
        matched = DOC_FENCE.match(doc_text)
        if fence_marker is None:
            if matched:
                fence_marker = matched.group(1)
                tokens = [t for t in re.split(r"[\s,]+", matched.group(2).strip()) if t]
                non_rust = {"text", "toml", "sh", "bash", "json", "yaml", "markdown", "md"}
                in_rust = not tokens or tokens[0] not in non_rust
                line_numbers = []
                code_lines = []
        elif doc_text.startswith(fence_marker) and not doc_text[len(fence_marker) :].strip():
            if in_rust and code_lines:
                yield line_numbers, "\n".join(code_lines)
            fence_marker = None
            in_rust = False
            line_numbers = []
            code_lines = []
        elif in_rust:
            raw = stripped[3:].removeprefix(" ")
            trimmed = raw.lstrip()
            unhidden = trimmed[2:] if trimmed.startswith("# ") else ("" if trimmed == "#" else raw)
            line_numbers.append(number)
            code_lines.append(unhidden)

    if fence_marker is not None and in_rust and code_lines:
        yield line_numbers, "\n".join(code_lines)


def assertion_bodies(source: str):
    """Yield `(line, sanitized_body | None)` for each assertion macro call."""
    length = len(source)
    index = 0
    while index < length:
        skipped = _skip_non_code(source, index)
        if skipped is not None:
            index, _, _ = skipped
            continue

        found = ASSERTION.match(source, index)
        if found and (index == 0 or not (source[index - 1].isalnum() or source[index - 1] == "_")):
            line = source.count("\n", 0, found.start()) + 1
            stack = [CLOSERS[found.group(1)]]
            cursor = found.end()
            cleaned: list[str] = []
            unterminated = False

            while cursor < length and stack:
                inner_skipped = _skip_non_code(source, cursor)
                if inner_skipped is not None:
                    cursor, replacement, ok = inner_skipped
                    if not ok:
                        unterminated = True
                        break
                    cleaned.append(replacement)
                    continue

                character = source[cursor]
                if character in CLOSERS:
                    stack.append(CLOSERS[character])
                    cleaned.append(character)
                elif character in ")]}":
                    if stack[-1] == character:
                        stack.pop()
                        if stack:
                            cleaned.append(character)
                    else:
                        unterminated = True
                        cursor += 1
                        break
                else:
                    cleaned.append(character)
                cursor += 1

            if unterminated or stack:
                yield line, None
            else:
                body = "".join(cleaned)
                yield line, body
                base_offset = source.count("\n", 0, found.end())
                raw_inner = source[found.end() : cursor - 1]
                for nested_line, nested_body in assertion_bodies(raw_inner):
                    yield base_offset + nested_line, nested_body
            index = cursor
            continue

        index += 1


def lends_mutably(body: str) -> bool:
    """Whether some call inside the assertion receives a `&mut` argument."""
    for borrow in MUTABLE_BORROW.finditer(body):
        depth = 0
        for position in range(borrow.start() - 1, -1, -1):
            character = body[position]
            if character in ")]}":
                depth += 1
            elif character in "([{" and depth:
                depth -= 1
            elif character in "([{" and CALLEE.search(body[:position]):
                return True
    return False


def split_group(source: str, start: int):
    """Split the bracketed group opening at `start` on its top-level commas."""
    parts = []
    depth = 0
    begin = start + 1
    for position in range(start, len(source)):
        character = source[position]
        if character in "([{<":
            depth += 1
        elif character in ")]}" or (character == ">" and source[position - 1] not in "-="):
            depth -= 1
            if depth == 0:
                parts.append(source[begin:position])
                return parts, position + 1
        elif character == "," and depth == 1:
            parts.append(source[begin:position])
            begin = position + 1
    return [], len(source)


def local_owning_helpers(source: str) -> set[str]:
    """Name each function of this file that takes an owned type by value."""
    owned = set(OWNED_TYPES)
    aliases = ALIAS.findall(source)
    while found := {name for name, target in aliases if target in owned} - owned:
        owned |= found
    helpers = set()
    for function in FUNCTION.finditer(source):
        position = function.end()
        if source[position : position + 1] == "<":
            _, position = split_group(source, position)
        opening = source.find("(", position)
        if opening < 0 or source[position:opening].strip():
            continue
        parameters, _ = split_group(source, opening)
        for parameter in parameters:
            value = VALUE_TYPE.match(PARAMETER_PATTERN.sub("", parameter, count=1))
            if value and value[1] in owned:
                helpers.add(function[1])
    return helpers


def _body_has_violation(body: str | None, local_helper: re.Pattern[str]) -> bool:
    return (
        body is None
        or bool(CONSUMING_METHOD.search(body))
        or bool(OWNING_HELPER.search(body))
        or bool(local_helper.search(body))
        or lends_mutably(body)
    )


def violations(source: str):
    helpers = local_owning_helpers(source)
    local_helper = re.compile(
        rf"(?<![\w.:])(?:{'|'.join(sorted(helpers)) or '(?!)'})\s*(?:::\s*<[^()]*>\s*)?\("
    )
    flagged: set[int] = set()
    for line, body in assertion_bodies(source):
        if _body_has_violation(body, local_helper):
            flagged.add(line)

    for line_numbers, example_source in _rustdoc_example_blocks(source):
        doc_helpers = helpers | local_owning_helpers(example_source)
        doc_local_helper = re.compile(
            rf"(?<![\w.:])(?:{'|'.join(sorted(doc_helpers)) or '(?!)'})\s*(?:::\s*<[^()]*>\s*)?\("
        )
        for rel_line, body in assertion_bodies(example_source):
            if _body_has_violation(body, doc_local_helper):
                flagged.add(line_numbers[min(rel_line - 1, len(line_numbers) - 1)])

    yield from sorted(flagged)


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    failures = []
    for directory in ("crates", "tests"):
        base = root / directory
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.rs")):
            if "target" in path.parts:
                continue
            for line in violations(path.read_text(encoding="utf-8")):
                failures.append(
                    f"{path.relative_to(root)}:{line}: move the required call before the assertion"
                )
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
