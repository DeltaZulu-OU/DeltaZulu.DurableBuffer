#!/usr/bin/env python3
"""Fail-closed version guard for the already-published DeltaZulu.DurableBuffer package."""
import argparse
import json
import pathlib
import re
import sys


def version_key(value):
    match = re.fullmatch(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?", value)
    if not match:
        raise ValueError(f"Unrecognised package version: {value!r}")
    core = tuple(int(part) for part in match.groups()[:3])
    suffix = match.group(4)
    if suffix is None:
        return core, 1, ()
    # NuGet release labels are case-insensitive; preserve hyphens inside
    # a label. Compare numeric identifiers numerically, not lexically.
    identifiers = tuple((0, int(p)) if p.isdigit() else (1, p.casefold())
                        for p in suffix.split("."))
    return core, 0, identifiers


def published_versions(feed_json, tags_text):
    data = json.loads(feed_json)
    if not isinstance(data, dict):
        raise ValueError("Malformed package feed response")
    versions = data.get("versions")
    if not isinstance(versions, list) or not versions or any(not isinstance(v, str) for v in versions):
        raise ValueError("Expected non-empty published version list for existing DurableBuffer package")
    result = list(versions)
    for line in tags_text.splitlines():
        parts = line.split("\t")
        if len(parts) != 2 or not re.fullmatch(r"[0-9a-f]{40,64}", parts[0]) or not parts[1].startswith("refs/tags/v"):
            raise ValueError("Malformed remote tag response")
        result.append(parts[1][len("refs/tags/v"):])
    for version in result:
        version_key(version)
    return result


def ensure_forward(candidate, versions):
    highest = max(versions, key=version_key)
    if version_key(candidate) <= version_key(highest):
        raise ValueError(f"Version {candidate!r} does not advance beyond reserved version {highest!r}")
    return highest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate")
    parser.add_argument("feed", type=pathlib.Path)
    parser.add_argument("tags", type=pathlib.Path)
    args = parser.parse_args()
    try:
        highest = ensure_forward(args.candidate, published_versions(
            args.feed.read_text(encoding="utf-8"), args.tags.read_text(encoding="utf-8")))
    except (OSError, ValueError) as exc:
        print(f"Package version guard: {exc}", file=sys.stderr)
        return 1
    print(f"Candidate {args.candidate} advances beyond {highest}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
