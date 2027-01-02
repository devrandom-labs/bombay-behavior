#!/usr/bin/env python3
"""Reject missing local files and fragments in the generated documentation."""

from __future__ import annotations

import argparse
from html.parser import HTMLParser
from pathlib import Path
import re
from urllib.parse import unquote, urlsplit


REFRESH_URL = re.compile(r"^\s*\d+\s*;\s*url\s*=\s*(.+?)\s*$", re.IGNORECASE)
SOURCE_LINE_RANGE = re.compile(r"^(\d+)-(\d+)$")


class DocumentLinks(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.fragments: set[str] = set()
        self.links: list[str] = []
        self.redirect: str | None = None

    def handle_starttag(
        self, tag: str, attributes: list[tuple[str, str | None]]
    ) -> None:
        values = dict(attributes)
        for key in ("id", "name"):
            fragment = values.get(key)
            if fragment is not None:
                self.fragments.add(fragment)
        if tag == "a" and values.get("href") is not None:
            self.links.append(values["href"])
        if tag == "meta" and (values.get("http-equiv") or "").lower() == "refresh":
            content = values.get("content") or ""
            matched = REFRESH_URL.match(content)
            if matched:
                self.redirect = matched.group(1).strip("'\"")


def parse_document(path: Path) -> DocumentLinks:
    parser = DocumentLinks()
    parser.feed(path.read_text(encoding="utf-8"))
    return parser


def local_target(site: Path, source: Path, link_path: str) -> Path:
    decoded = unquote(link_path)
    if decoded.startswith("/"):
        return site / decoded.removeprefix("/")
    return source.parent / decoded


def _resolve_redirect(
    site_root: Path, target: Path, documents: dict[Path, DocumentLinks]
) -> Path | None:
    visited: set[Path] = set()
    current = target
    while current not in visited:
        visited.add(current)
        document = documents.get(current)
        if document is None:
            document = parse_document(current)
            documents[current] = document
        if document.redirect is None:
            return current
        redirect_link = urlsplit(document.redirect)
        if redirect_link.scheme or redirect_link.netloc or not redirect_link.path:
            return current
        next_target = local_target(site_root, current, redirect_link.path)
        if redirect_link.path.endswith("/"):
            next_target = next_target / "index.html"
        next_target = next_target.resolve()
        if not next_target.is_relative_to(site_root) or not next_target.exists():
            return None
        current = next_target
    return None


def _has_fragment(
    site_root: Path, target: Path, document: DocumentLinks, raw_fragment: str
) -> bool:
    decoded = unquote(raw_fragment)
    if raw_fragment in document.fragments or decoded in document.fragments:
        return True
    line_range = SOURCE_LINE_RANGE.match(decoded)
    if line_range and "src" in target.relative_to(site_root).parts:
        start, end = int(line_range.group(1)), int(line_range.group(2))
        return (
            start <= end
            and line_range.group(1) in document.fragments
            and line_range.group(2) in document.fragments
        )
    return False


def validate(site: Path) -> list[str]:
    if not site.is_dir():
        return [f"{site}: site directory does not exist"]

    site_root = site.resolve()
    documents = {
        path.resolve(): parse_document(path) for path in sorted(site_root.rglob("*.html"))
    }
    if not documents:
        return [f"{site}: no HTML documents found"]

    failures: list[str] = []

    for source, document in list(documents.items()):
        for href in document.links:
            link = urlsplit(href)
            if link.scheme or link.netloc:
                continue

            target = local_target(site_root, source, link.path)
            if not link.path:
                target = source
            elif link.path.endswith("/"):
                target = target / "index.html"

            target = target.resolve()
            if not target.is_relative_to(site_root) or not target.exists():
                failures.append(f"{source.relative_to(site_root)}: {href}")
                continue

            if link.fragment and target.suffix == ".html":
                resolved_target = _resolve_redirect(site_root, target, documents)
                if resolved_target is None:
                    failures.append(
                        f"{source.relative_to(site_root)}: {href} (broken redirect)"
                    )
                    continue
                target_document = documents.get(resolved_target)
                if target_document is None:
                    target_document = parse_document(resolved_target)
                    documents[resolved_target] = target_document
                if not _has_fragment(site_root, resolved_target, target_document, link.fragment):
                    failures.append(
                        f"{source.relative_to(site_root)}: {href} (missing fragment)"
                    )

    return failures


def main() -> int:
    arguments = argparse.ArgumentParser()
    arguments.add_argument("site", type=Path)
    site = arguments.parse_args().site

    failures = validate(site)
    if failures:
        print("Broken generated-documentation links:")
        for failure in failures:
            print(f"- {failure}")
        return 1

    print(f"Validated local links under {site}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
