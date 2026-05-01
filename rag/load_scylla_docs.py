#!/usr/bin/env python3
"""
Load ScyllaDB documentation into the RAG demo.

Reads RST and MD files from cloned docs repos and uploads them via the API.

Usage:
    python3 load_scylla_docs.py                    # upload all docs
    python3 load_scylla_docs.py --dir <path>       # upload from a specific dir
    python3 load_scylla_docs.py --dry-run          # list files without uploading
"""

import argparse
import re
import sys
from pathlib import Path

import requests

API_URL = "http://localhost:8000/ingest/upload"

DEFAULT_DIRS = [
    Path(__file__).parent / "scylla_docs_cache",
]


def strip_rst(text: str) -> str:
    """Remove RST markup, leaving readable plain text."""
    # Directives: .. directive:: args / .. directive::
    text = re.sub(r"\.\. \w[\w-]*::.*\n([ \t]+.*\n)*", "", text)
    # Inline roles: :role:`text` -> text
    text = re.sub(r":[a-z][\w-]*:`([^`]*)`", r"\1", text)
    # Hyperlink targets: .. _name: url
    text = re.sub(r"\.\. _[^:]+:.*\n", "", text)
    # Anonymous hyperlinks: `text <url>`__
    text = re.sub(r"`([^`<]+)\s*<[^>]+>`__?", r"\1", text)
    # Backtick references: `text`_
    text = re.sub(r"`([^`]+)`_+", r"\1", text)
    # Underline/overline heading decoration
    text = re.sub(r"^[=\-~^#*+]{3,}\s*$", "", text, flags=re.MULTILINE)
    # Comment blocks
    text = re.sub(r"\.\. .*\n([ \t]+.*\n)*", "", text)
    # Collapse 3+ blank lines
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def strip_md(text: str) -> str:
    """Light cleanup of Markdown — it's already readable."""
    # Remove HTML comments
    text = re.sub(r"<!--.*?-->", "", text, flags=re.DOTALL)
    # Remove raw HTML tags
    text = re.sub(r"<[^>]+>", "", text)
    # Collapse 3+ blank lines
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def process_file(path: Path) -> str | None:
    try:
        raw = path.read_text(encoding="utf-8", errors="replace")
    except Exception as e:
        print(f"  WARN: could not read {path}: {e}")
        return None

    if path.suffix == ".rst":
        text = strip_rst(raw)
    elif path.suffix in (".md", ".markdown"):
        text = strip_md(raw)
    else:
        text = raw.strip()

    if len(text) < 100:
        return None
    return text


def find_docs(root: Path) -> list[Path]:
    return sorted(root.rglob("*") if root.is_dir() else [root]
                  if root.suffix in (".rst", ".md", ".txt") else [])


def upload(path: Path, content: str) -> bool:
    name = path.with_suffix(".txt").name
    try:
        resp = requests.post(
            API_URL,
            files={"file": (name, content.encode("utf-8"), "text/plain")},
            timeout=120,
        )
        if resp.status_code == 200:
            chunks = resp.json().get("total_chunks", "?")
            print(f"  ✓ {name} → {chunks} chunks")
            return True
        else:
            print(f"  ✗ {name}: {resp.status_code} {resp.text[:100]}")
            return False
    except Exception as e:
        print(f"  ✗ {name}: {e}")
        return False


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", action="append", dest="dirs",
                        help="Directory to load (repeatable)")
    parser.add_argument("--dry-run", action="store_true",
                        help="List files without uploading")
    args = parser.parse_args()

    roots = [Path(d) for d in args.dirs] if args.dirs else DEFAULT_DIRS

    all_files: list[Path] = []
    for root in roots:
        if not root.exists():
            print(f"WARN: {root} does not exist, skipping")
            continue
        found = [f for f in root.rglob("*")
                 if f.suffix in (".rst", ".md", ".txt") and f.is_file()]
        print(f"{root}: {len(found)} files")
        all_files.extend(found)

    if not all_files:
        print("No files found.")
        sys.exit(1)

    print(f"\nTotal: {len(all_files)} files\n")

    if args.dry_run:
        for f in all_files:
            print(f"  {f}")
        return

    ok = failed = skipped = 0
    for i, path in enumerate(all_files, 1):
        print(f"[{i:3d}/{len(all_files)}] {path.relative_to(path.parents[len(path.parts)-2])} ... ", end="", flush=True)
        content = process_file(path)
        if content is None:
            print("skip (too short)")
            skipped += 1
            continue
        if upload(path, content):
            ok += 1
        else:
            failed += 1

    print(f"\n{'='*60}")
    print(f"Done: {ok} uploaded, {failed} failed, {skipped} skipped")


if __name__ == "__main__":
    main()
