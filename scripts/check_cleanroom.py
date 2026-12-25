# Copyright 2026 Cohavora Authors.
# SPDX-License-Identifier: Apache-2.0

"""Static clean-room license and lineage compliance gate for cohavora-server."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys


SPDX_HEADER = "SPDX-License-Identifier: Apache-2.0"

FORBIDDEN_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("openim" + "sdk", re.compile(r"openim" + r"sdk", re.IGNORECASE)),
    ("OpenIM-2023-copyright", re.compile(r"Copyright\s+©\s+2023\s+Open" + r"IM")),
    ("A" + "GPL", re.compile(r"\bA" + r"GPL\b", re.IGNORECASE)),
    ("G" + "PL-3.0", re.compile(r"\bA?G" + r"PL-3\.0\b", re.IGNORECASE)),
]

README_EXEMPTION_RE = re.compile(
    r"\bzero\b.*(?:A" + r"GPL-3\.0|openim" + r"sdk)",
    re.IGNORECASE,
)

DEPENDENCY_FORBIDDEN_RE = re.compile(
    r"\b(?:GNU\s+(?:AFFERO\s+|LESSER\s+)?GENERAL\s+PUBLIC\s+LICENSE|A"
    + r"GPL(?:-\d+(?:\.\d+)?)?|G"
    + r"PL-\d+(?:\.\d+)?|LGPL-\d+(?:\.\d+)?)\b",
    re.IGNORECASE,
)

MPL2_HEADER_RE = re.compile(
    r"Mozilla\s+Public\s+License(?:,)?\s+version\s+2\.0",
    re.IGNORECASE,
)
MPL2_SECONDARY_DEF_RE = re.compile(
    r'1\.12\.\s+"Secondary License"\s+means\s+either\s+the\s+GNU\s+General\s+Public\s+License,\s+'
    r"Version\s+2\.0,\s+the\s+GNU\s+Lesser\s+General\s+Public\s+License,\s+Version\s+2\.1,\s+"
    r"the\s+GNU\s+Affero\s+General\s+Public\s+License,\s+Version\s+3\.0,\s+or\s+any\s+later\s+versions\s+of\s+those\s+licenses\.",
    re.IGNORECASE | re.DOTALL,
)


def strip_standard_mpl2_secondary_clause(lic_text: str) -> str:
    head = "\n".join(lic_text.splitlines()[:5])
    if MPL2_HEADER_RE.search(head) and not DEPENDENCY_FORBIDDEN_RE.search(head):
        return MPL2_SECONDARY_DEF_RE.sub("", lic_text, count=1)
    return lic_text

SKIP_DIRS = {".git", ".cache", "out", "__pycache__", ".pytest_cache", ".venv", "node_modules"}
SPDX_EXTENSIONS = {".go", ".proto", ".py"}


def escape_go_module_path(mod_path: str) -> str:
    return re.sub(r"[A-Z]", lambda m: "!" + m.group(0).lower(), mod_path)


def iter_working_files(root: Path) -> list[Path]:
    files: list[Path] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS)
        for name in sorted(filenames):
            files.append(Path(dirpath) / name)
    return files


def check_root_license(root: Path) -> list[str]:
    errors: list[str] = []
    lic_path = root / "LICENSE"
    if not lic_path.is_file():
        return [f"missing root LICENSE file: {lic_path}"]
    text = lic_path.read_text(encoding="utf-8", errors="replace")
    if "Apache License" not in text or "Version 2.0" not in text:
        errors.append("LICENSE must be Apache License Version 2.0")
    upper = text.upper()
    if "A" + "GPL" in upper or "GNU GENERAL PUBLIC" in upper:
        errors.append("LICENSE must not contain AGPL or GNU GENERAL PUBLIC terms")
    return errors


def is_excluded_from_pattern_scan(rel_posix: str) -> bool:
    if rel_posix == "scripts/check_cleanroom.py":
        return True
    if rel_posix.startswith("docs/specs/"):
        return True
    return False


def check_files(root: Path) -> tuple[list[str], int, int]:
    errors: list[str] = []
    scanned_files = 0
    spdx_checked = 0

    for path in iter_working_files(root):
        rel_posix = path.relative_to(root).as_posix()
        try:
            raw = path.read_bytes()
        except OSError as exc:
            errors.append(f"{rel_posix}: failed to read file: {exc}")
            continue

        # Skip binary files for text pattern scanning unless it is a source extension.
        is_binary = b"\x00" in raw[:4096]
        text = raw.decode("utf-8", errors="replace") if not is_binary else ""

        if path.suffix in SPDX_EXTENSIONS and not path.name.endswith(".pb.go"):
            spdx_checked += 1
            header_lines = text.splitlines()[:20]
            if not any(SPDX_HEADER in line for line in header_lines):
                errors.append(f"{rel_posix}: missing '{SPDX_HEADER}' in file header")

        if is_binary or is_excluded_from_pattern_scan(rel_posix):
            continue

        scanned_files += 1
        for lineno, line in enumerate(text.splitlines(), start=1):
            if rel_posix == "README.md" and README_EXEMPTION_RE.search(line):
                continue
            for label, pattern in FORBIDDEN_PATTERNS:
                if pattern.search(line):
                    errors.append(f"{rel_posix}:{lineno}: forbidden clean-room pattern '{label}' matched")

    return errors, scanned_files, spdx_checked


def parse_go_mod_requires(go_mod_path: Path) -> tuple[list[tuple[str, str]], list[str]]:
    errors: list[str] = []
    reqs: list[tuple[str, str]] = []
    text = go_mod_path.read_text(encoding="utf-8", errors="replace")

    in_require_block = False
    for lineno, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.split("//", 1)[0].strip()
        if not line:
            continue
        if re.search(r"openim" + r"sdk", line, re.IGNORECASE):
            errors.append(f"go.mod:{lineno}: forbidden openim" + "sdk reference")
        if line == "require (":
            in_require_block = True
            continue
        if in_require_block and line == ")":
            in_require_block = False
            continue
        if line.startswith("require "):
            line = line[len("require "):].strip()
            parts = line.split()
            if len(parts) >= 2:
                reqs.append((parts[0], parts[1]))
            continue
        if in_require_block:
            parts = line.split()
            if len(parts) >= 2:
                reqs.append((parts[0], parts[1]))

    return reqs, errors


def resolve_gomodcache(explicit: str | None) -> Path | None:
    if explicit:
        p = Path(explicit)
        return p if p.is_dir() else None
    env_val = os.environ.get("GOMODCACHE", "").strip()
    if env_val:
        p = Path(env_val)
        if p.is_dir():
            return p
    try:
        out = subprocess.check_output(
            ["go", "env", "GOMODCACHE"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=10,
        ).strip()
        if out:
            p = Path(out)
            if p.is_dir():
                return p
    except (OSError, subprocess.SubprocessError):
        pass
    return None


def check_go_dependencies(root: Path, gomodcache_arg: str | None) -> tuple[list[str], int]:
    errors: list[str] = []
    go_mod_path = root / "go.mod"
    if not go_mod_path.is_file():
        return [f"missing go.mod at {go_mod_path}"], 0

    reqs, mod_errors = parse_go_mod_requires(go_mod_path)
    errors.extend(mod_errors)

    # Also collect any transitive modules from go.sum if present.
    seen: set[tuple[str, str]] = set(reqs)
    go_sum_path = root / "go.sum"
    if go_sum_path.is_file():
        for raw_line in go_sum_path.read_text(encoding="utf-8", errors="replace").splitlines():
            parts = raw_line.split()
            if len(parts) < 2:
                continue
            mod_path, ver = parts[0], parts[1]
            if ver.endswith("/go.mod"):
                ver = ver[: -len("/go.mod")]
            if re.search(r"openim" + r"sdk", mod_path, re.IGNORECASE):
                errors.append(f"go.sum: forbidden openim" + f"sdk module {mod_path}")
            seen.add((mod_path, ver))

    cache_dir = resolve_gomodcache(gomodcache_arg)
    licenses_checked = 0
    if cache_dir is None:
        return errors, licenses_checked

    for mod_path, ver in sorted(seen):
        mod_dir = cache_dir / f"{escape_go_module_path(mod_path)}@{ver}"
        if not mod_dir.is_dir():
            continue
        license_files = [
            p
            for p in mod_dir.iterdir()
            if p.is_file() and (p.name.upper().startswith("LICEN") or p.name.upper().startswith("COPYING"))
        ]
        for lf in license_files:
            licenses_checked += 1
            lic_text = strip_standard_mpl2_secondary_clause(
                lf.read_text(encoding="utf-8", errors="replace")
            )
            m = DEPENDENCY_FORBIDDEN_RE.search(lic_text)
            if m:
                errors.append(
                    f"dependency {mod_path}@{ver} ({lf.name}) contains forbidden license term: {m.group(0)}"
                )

    return errors, licenses_checked


def main() -> int:
    parser = argparse.ArgumentParser(description="Clean-room license & lineage compliance check")
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent)
    parser.add_argument("--gomodcache", default=None)
    args = parser.parse_args()

    root = args.root.resolve()
    all_errors: list[str] = []

    all_errors.extend(check_root_license(root))
    file_errors, scanned_files, spdx_checked = check_files(root)
    all_errors.extend(file_errors)
    dep_errors, dep_licenses_checked = check_go_dependencies(root, args.gomodcache)
    all_errors.extend(dep_errors)

    if all_errors:
        print(f"CLEANROOM_CHECK_FAILED ({len(all_errors)} issue(s)):", file=sys.stderr)
        for err in all_errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"CLEANROOM_CHECK_PASSED: scanned={scanned_files} files, "
        f"spdx_checked={spdx_checked}, cached_dep_licenses_checked={dep_licenses_checked}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
