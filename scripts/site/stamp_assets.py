"""
scripts/site/stamp_assets.py

Adds a version tag to every page's links to the site's own styles and scripts
(assets/css/*.css, assets/js/*.js): ?v= and the first 8 characters of the file's SHA-1. Browsers keep
those files for a while (GitHub Pages: 10 minutes), so without the tag a page published a moment ago
can run with the old styles and scripts. With it, a changed file has a new address and the browser
fetches it.

Rerun after changing any file in assets/css or assets/js:

    python scripts/site/stamp_assets.py

--check changes nothing and exits 1 if a tag is missing or out of date (tests/test_end_to_end.py, 0b).
"""

import argparse
import glob
import hashlib
import os
import re
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
LINK = re.compile(r'((?:href|src)=")(assets/(?:css|js)/[^"?#]+\.(?:css|js))(\?v=[0-9a-f]*)?(")')


def version(path: str, cache: dict[str, str]) -> str | None:
    """First 8 characters of the file's SHA-1, or None if the file isn't there. Line endings are
    read as LF, so a clone that checks files out with CRLF gets the same tag as GitHub's copy."""
    if path not in cache:
        full = os.path.join(REPO_ROOT, *path.split("/"))
        if not os.path.exists(full):
            cache[path] = None
        else:
            with open(full, "rb") as f:
                cache[path] = hashlib.sha1(f.read().replace(b"\r\n", b"\n")).hexdigest()[:8]
    return cache[path]


def stamp(page: str, cache: dict[str, str]) -> tuple[str, list[str]]:
    """The page with every link tagged, and the links whose tag changed."""
    changed = []

    def fix(m: re.Match) -> str:
        v = version(m.group(2), cache)
        if v is None:
            return m.group(0)
        tag = f"?v={v}"
        if m.group(3) != tag:
            changed.append(m.group(2))
        return m.group(1) + m.group(2) + tag + m.group(4)

    return LINK.sub(fix, page), changed


def main() -> None:
    parser = argparse.ArgumentParser(description="Tag the pages' style and script links with each file's version.")
    parser.add_argument("--check", action="store_true", help="change nothing; exit 1 if a tag is missing or out of date")
    args = parser.parse_args()

    cache: dict[str, str] = {}
    stale = 0
    for path in sorted(glob.glob(os.path.join(REPO_ROOT, "*.html"))):
        with open(path, encoding="utf-8", newline="") as f:
            page = f.read()
        new, changed = stamp(page, cache)
        if not changed:
            continue
        name = os.path.basename(path)
        stale += 1
        if args.check:
            print(f"[FAIL] {name}: tag missing or out of date for {', '.join(sorted(set(changed)))}")
            continue
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8", newline="") as f:
            f.write(new)
        os.replace(tmp, path)
        print(f"[OK]   {name}: {len(changed)} link(s) tagged")
    if args.check:
        if stale:
            sys.exit(1)
        print("[OK]   Every page's style and script links have current version tags")
    elif not stale:
        print("[OK]   Nothing to change")


if __name__ == "__main__":
    main()
