"""Check that every committed result path used by the repo resolves."""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKIP = {
    ".git",
    ".cache",
    ".venv",
    "frontend/node_modules",
    "frontend/out",
    "dist",
    "tmp",
    "workloads/results/final-course",
    "docs/final",
}
PATTERN = re.compile(r"workloads/results/[A-Za-z0-9_./-]+")
seen: dict[str, list[str]] = {}
for path in ROOT.rglob("*"):
    rel = path.relative_to(ROOT).as_posix()
    if any(rel == item or rel.startswith(item + "/") for item in SKIP):
        continue
    if rel.startswith("scripts/final_course_"):
        continue
    if not path.is_file() or path.suffix.lower() in {
        ".pdf",
        ".png",
        ".jpg",
        ".jpeg",
        ".mp4",
        ".webm",
    }:
        continue
    try:
        text = path.read_text()
    except UnicodeDecodeError:
        continue
    for match in PATTERN.finditer(text):
        result = match.group(0).rstrip(".,):")
        # Ignore template fragments such as recovery-{copies * 3}; they are not paths.
        if "{" in result or "}" in result or result.endswith("-"):
            continue
        seen.setdefault(result, []).append(rel)
missing = {item: users for item, users in seen.items() if not (ROOT / item).exists()}
if missing:
    for item, users in sorted(missing.items()):
        print(f"MISSING {item} referenced by {', '.join(sorted(set(users)))}")
    sys.exit(1)
print(f"Checked {len(seen)} result paths, all resolve")
