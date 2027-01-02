"""
scripts/site/build_publish.py

Copies the files the website needs into one folder (_site/ by default), for Cloudflare Pages to publish.
The repo holds much more than the site (staging files, season CSVs, the combined master, scripts), and
Cloudflare publishes only what is in this folder.

Cloudflare runs it on every push to main:
    build command:     python3 scripts/site/build_publish.py
    output directory:  _site

What goes in:
  - every page (*.html at the top of the repo) except the old test pages in OLD_PAGES and sidebar.html
  - assets/css, assets/js and images, except the old theme's files in THEME_FILES, which only the old
    test pages use
  - the data the pages load: assets/data/site/, league-table-site*.csv, all-time-peaks.csv,
    reports/data_through.json
  - site.webmanifest (the name, icon and full-screen setting for a phone's home screen)
  - _redirects (Cloudflare's: short addresses like /p/jalen-brunson/2025-26 show p.html)
  - robots.txt, and sitemap.xml, which it writes: the address of every page except 404.html (the page
    Cloudflare shows for an address that doesn't exist) and p.html, as Cloudflare serves them (no .html)

Then it checks that every local file a page links to (src= and href=) is in the folder, that no file is
over Cloudflare's 25 MiB limit, and that there are fewer than 20,000 files. Exits 1 if any check fails, so
Cloudflare keeps the last good version of the site.

Only files git tracks are copied, so a local clone gets the same folder as Cloudflare's (without git, every
file in the repo folder that matches the rules above).

    python scripts/site/build_publish.py                 build _site/
    python scripts/site/build_publish.py --out other     build somewhere else
"""

import argparse
import os
import re
import shutil
import subprocess
import sys
from urllib.parse import quote, unquote

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Old drafts and test pages at the top of the repo that the site doesn't link to. Not published.
OLD_PAGES = {
    "2025 playoffs.html",
    "Current season copy.html",
    "bubble chart.html",
    "custom league table.html",
    "elements.html",
    "league table.html",
    "player career.html",
    "player season.html",
    "team summary formatting test.html",
    "team summary.html",
    "sidebar.html",          # the menu every page copies; not a page itself
}

FOLDERS = ["assets/css/", "assets/js/", "images/", "assets/data/site/"]

# The HTML5 UP theme's files (and the Font Awesome icons it loaded): only the old test pages use them,
# so the published site leaves them out
THEME_FILES = {
    "assets/css/main.css",
    "assets/css/fontawesome-all.min.css",
    "assets/js/main.js",
    "assets/js/util.js",
    "assets/js/browser.min.js",
    "assets/js/breakpoints.min.js",
}
FILES = [
    "robots.txt",
    "_redirects",
    "site.webmanifest",
    "assets/data/league-table-site.csv",
    "assets/data/league-table-site-playoffs.csv",
    "assets/data/all-time-peaks.csv",
    "assets/data/league-table-site-title.csv",
    "assets/data/all-time-peaks-title.csv",
    "reports/data_through.json",
]

SITE_URL = "https://creatingbuckets.com/"
NOT_FOUND = "404.html"
SHORT_LINKS = "p.html"                  # sends short addresses (/p/jalen-brunson/2025-26) on to the player's page

MAX_FILE_BYTES = 25 * 1024 * 1024      # Cloudflare Pages: 25 MiB per file
MAX_FILES = 20000                      # Cloudflare Pages free plan: 20,000 files

LINK = re.compile(r'(?:src|href)="([^"]+)"')


def tracked_files() -> list[str]:
    """Every file git tracks, as repo-relative paths with forward slashes. Without git (or outside a
    clone), every file in the repo folder."""
    try:
        out = subprocess.run(["git", "-c", "core.quotepath=off", "ls-files", "-z"], cwd=REPO_ROOT,
                             capture_output=True, check=True)
        return [p for p in out.stdout.decode("utf-8").split("\0") if p]
    except (OSError, subprocess.CalledProcessError):
        print("[WARN] git ls-files failed; copying every file in the repo folder")
        paths = []
        for root, dirs, names in os.walk(REPO_ROOT):
            dirs[:] = [d for d in dirs if d != ".git"]
            for n in names:
                paths.append(os.path.relpath(os.path.join(root, n), REPO_ROOT).replace("\\", "/"))
        return paths


def wanted(path: str) -> bool:
    if path in FILES:
        return True
    if path in THEME_FILES:
        return False
    if "/" not in path:
        return path.endswith(".html") and path not in OLD_PAGES
    return any(path.startswith(f) for f in FOLDERS)


def local_links(html: str) -> list[str]:
    """Repo-relative paths of the local files a page links to (no other sites, anchors, mail or
    links built in JavaScript)."""
    paths = []
    for link in LINK.findall(html):
        if re.match(r"^[a-z]+:", link, re.I) or link.startswith(("#", "//")) or "'" in link or "+" in link:
            continue
        path = unquote(link.split("#")[0].split("?")[0].replace("&amp;", "&")).lstrip("/")
        if path:
            paths.append(path)
    return paths


def sitemap(pages: list[str]) -> str:
    """sitemap.xml listing each page at the address Cloudflare serves it from."""
    urls = []
    for p in sorted(pages):
        if p in (NOT_FOUND, SHORT_LINKS):
            continue
        name = "" if p == "index.html" else quote(p[:-len(".html")])
        urls.append(f"  <url><loc>{SITE_URL}{name}</loc></url>")
    return ('<?xml version="1.0" encoding="UTF-8"?>\n'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n' + "\n".join(urls) + "\n</urlset>\n")


def main() -> int:
    ap = argparse.ArgumentParser(description="Copy the website's files into one folder for Cloudflare Pages.")
    ap.add_argument("--out", default="_site", help="output folder, relative to the repo (default _site)")
    args = ap.parse_args()

    out = os.path.join(REPO_ROOT, args.out)
    tmp = out + ".tmp"
    if os.path.exists(tmp):
        shutil.rmtree(tmp)

    files = [p for p in tracked_files() if wanted(p)]
    total = 0
    for p in files:
        src = os.path.join(REPO_ROOT, *p.split("/"))
        dst = os.path.join(tmp, *p.split("/"))
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copy2(src, dst)
        total += os.path.getsize(dst)

    pages = [p for p in files if p.endswith(".html")]
    os.makedirs(tmp, exist_ok=True)
    with open(os.path.join(tmp, "sitemap.xml"), "w", encoding="utf-8", newline="\n") as f:
        f.write(sitemap(pages))

    problems = []
    have = set(files)
    for p in files:
        if not p.endswith(".html"):
            continue
        with open(os.path.join(tmp, p), encoding="utf-8") as f:
            html = f.read()
        for link in sorted(set(local_links(html))):
            if link not in have:
                problems.append(f"{p} links to {link}, which isn't published")
    for p in files:
        size = os.path.getsize(os.path.join(tmp, *p.split("/")))
        if size > MAX_FILE_BYTES:
            problems.append(f"{p} is {size / 2**20:.1f} MiB, over Cloudflare's 25 MiB limit")
    if len(files) >= MAX_FILES:
        problems.append(f"{len(files)} files, over Cloudflare's limit of {MAX_FILES}")

    if problems:
        shutil.rmtree(tmp)
        for msg in problems:
            print(f"[FAIL] {msg}")
        return 1

    if os.path.exists(out):
        shutil.rmtree(out)
    os.replace(tmp, out)
    print(f"[OK]   {args.out}/: {len(files) + 1} files ({len(pages)} pages), {total / 2**20:.1f} MiB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
