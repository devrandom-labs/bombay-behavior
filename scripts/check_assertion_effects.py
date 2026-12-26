"""Reject required transitions and ownership transfers inside test assertions."""

from __future__ import annotations

import re
import sys
from pathlib import Path


ASSERTION = re.compile(r"\b(?:prop_|debug_)?assert(?:_eq|_ne)?!\s*\(")
CONSUMING_METHOD = re.compile(
    r"\.(?:into_[A-Za-z_]+|into_iter|take|pop|next|insert|remove|"
    r"transition|initialize|receive|on|accept|reject|offer_next_to_source|"
    r"interpret|settle)\s*\("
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


def assertion_bodies(source: str):
    """Yield assertion locations and bodies, preserving nested calls."""
    for found in ASSERTION.finditer(source):
        position = found.end()
        depth = 1
        quoted = False
        escaped = False
        while depth and position < len(source):
            character = source[position]
            if quoted:
                if escaped:
                    escaped = False
                elif character == "\\":
                    escaped = True
                elif character == '"':
                    quoted = False
            elif character == '"':
                quoted = True
            elif character == "'" and position + 2 < len(source) and source[position + 2] == "'":
                position += 3
                continue
            elif (
                character == "'"
                and source[position + 1 : position + 2] == "\\"
                and source[position + 3 : position + 4] == "'"
            ):
                position += 4
                continue
            elif character == "(":
                depth += 1
            elif character == ")":
                depth -= 1
            position += 1
        if depth == 0:
            yield source.count("\n", 0, found.start()) + 1, source[found.end() : position - 1]


def lends_mutably(body: str) -> bool:
    """Whether some call inside the assertion receives a `&mut` argument.

    A `&mut` operand compared by the assertion itself, or inside a macro
    pattern, lends nothing to a callee and stays legal.
    """
    for borrow in MUTABLE_BORROW.finditer(body):
        depth = 0
        for position in range(borrow.start() - 1, -1, -1):
            character = body[position]
            if character in ")]}":
                depth += 1
            elif character in "([{" and depth:
                depth -= 1
            elif character == "(" and CALLEE.search(body[:position]):
                return True
    return False


def split_group(source: str, start: int):
    """Split the bracketed group opening at `start` on its top-level commas.

    Returns the parts and the position after the closing bracket. The `>` of an
    arrow closes nothing.
    """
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


def violations(source: str):
    helpers = local_owning_helpers(source)
    local_helper = re.compile(
        rf"(?<![\w.:])(?:{'|'.join(sorted(helpers)) or '(?!)'})\s*(?:::\s*<[^()]*>\s*)?\("
    )
    for line, body in assertion_bodies(source):
        if (
            CONSUMING_METHOD.search(body)
            or OWNING_HELPER.search(body)
            or local_helper.search(body)
            or lends_mutably(body)
        ):
            yield line


def main() -> int:
    failures = []
    for path in Path("crates").rglob("*.rs"):
        if "target" in path.parts:
            continue
        for line in violations(path.read_text()):
            failures.append(f"{path}:{line}: move the required call before the assertion")
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
