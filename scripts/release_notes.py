#!/usr/bin/env python
"""Extract the release notes for the pushed tag from CHANGELOG.md -> RELEASE_NOTES.md.
Called by .github/workflows/release.yml: python scripts/release_notes.py vX.Y.Z
(the tag is passed as argv so no GITHUB_* env override is needed)."""
import pathlib
import re
import sys

tag = sys.argv[1] if len(sys.argv) > 1 else ""
text = pathlib.Path("CHANGELOG.md").read_text(encoding="utf-8")
m = re.search(rf"## {re.escape(tag)}.*?(?=\n## |\Z)", text, re.S)
pathlib.Path("RELEASE_NOTES.md").write_text(
    m.group(0).strip() if m else f"(no CHANGELOG section for {tag} - see CHANGELOG.md)",
    encoding="utf-8")
print(f"wrote RELEASE_NOTES.md for {tag}")
