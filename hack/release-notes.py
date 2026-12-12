#!/usr/bin/env python3
"""Print the release notes of one version from CHANGELOG.md (used by the release workflow).

usage: hack/release-notes.py <version, e.g. 0.1.0> < CHANGELOG.md

GitHub renders every line break in release notes, unlike in Markdown files, so lines that
CHANGELOG.md wraps within a paragraph or list item are joined. Link reference definitions
(the CHANGELOG's version links) are left out. Exits with status 1 if the version has no section.
"""
import re
import sys

version = sys.argv[1]
section, found = [], False
for line in sys.stdin.read().split("\n"):
    if line.startswith("## ["):
        found = line.startswith(f"## [{version}]")
        if found:
            continue
    if found:
        section.append(line)

BLOCK_START = re.compile(r"\s*([-*+]|\d+[.)])\s|#|\||>|```")
LINK_DEF = re.compile(r"\[[^\]]+\]:\s")
out, in_code = [], False
for line in section:
    if line.startswith("```"):
        in_code = not in_code
        out.append(line)
    elif in_code:
        out.append(line)
    elif LINK_DEF.match(line):
        continue
    elif (line.strip() and out and out[-1].strip() and not BLOCK_START.match(line)
          and not out[-1].lstrip().startswith(("#", "|", "```"))):
        out[-1] = out[-1].rstrip() + " " + line.strip()  # continuation of a paragraph or list item
    else:
        out.append(line)

notes = "\n".join(out).strip()
if not notes:
    print(f"CHANGELOG.md has no section '## [{version}]'", file=sys.stderr)
    sys.exit(1)
print(notes)
