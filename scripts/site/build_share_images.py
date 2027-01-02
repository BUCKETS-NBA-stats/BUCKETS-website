"""
scripts/site/build_share_images.py

Makes the pictures that show in a link preview (Discord, X, iMessage and the like): one for the site and
one for each article listed in insights.html. Each is 1200 x 630, the size those apps expect, in the
site's own colours and font:

    images/share/site.png               every page that has no picture of its own
    images/share/<page>.png             an article page (its file name, spaces as hyphens)

build_nav.py points each page's preview at its own picture when one exists, and at site.png otherwise.
A new article: add it to insights.html, then run this script and build_nav.py.

The pictures are drawn by Chrome (or Edge) without a window, from a small page written to a temporary
folder; the font comes from Google Fonts, so this needs the internet.

    python scripts/site/build_share_images.py            # every picture
    python scripts/site/build_share_images.py --only site
"""

import argparse
import html
import os
import re
import subprocess
import sys
import tempfile

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
OUT_DIR = os.path.join(REPO_ROOT, "images", "share")
WIDTH, HEIGHT = 1200, 630
BROWSERS = [
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
]

SITE_TITLE = "A new way to measure who creates offense in the NBA"

TEMPLATE = """<!DOCTYPE html>
<html><head><meta charset="utf-8" />
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Source+Sans+3:wght@400;600;700&display=block" />
<style>
	* {{ box-sizing: border-box; margin: 0; padding: 0; }}
	html, body {{ width: {w}px; height: {h}px; overflow: hidden; }}
	body {{ background: #fff; color: #16191d; display: flex; flex-direction: column;
	        font-family: "Source Sans 3", sans-serif; }}
	.bar {{ align-items: center; background: #16191d; display: flex; font-size: 40px; height: 108px;
	        padding: 0 72px; }}
	.bar svg {{ flex: none; height: 68px; margin-right: 20px; width: 68px; }}
	.bar strong {{ color: #fff; font-weight: 700; }}
	.main {{ display: flex; flex: 1; flex-direction: column; justify-content: center; padding: 0 72px; }}
	h1 {{ font-size: {size}px; font-weight: 700; letter-spacing: -0.01em; line-height: 1.08; text-wrap: balance; }}
	.rule {{ background: #e5484d; height: 10px; margin-top: 40px; width: 140px; }}
</style></head>
<body>
	<div class="bar">{logo}<strong>Creating Buckets</strong></div>
	<div class="main">
		<h1>{title}</h1>
		<div class="rule"></div>
	</div>
</body></html>
"""


def share_name(page: str) -> str:
    """The picture's file name for a page: 'wemby off ball.html' -> 'wemby-off-ball.png'."""
    return re.sub(r"\s+", "-", os.path.splitext(page)[0].strip()) + ".png"


def articles() -> list[tuple[str, str]]:
    """(page, title) for each article in insights.html, in its order."""
    with open(os.path.join(REPO_ROOT, "insights.html"), encoding="utf-8") as f:
        text = f.read()
    found = []
    for href, title in re.findall(r'<a class="article-title" href="([^"]+)">(.*?)</a>', text, re.S):
        found.append((href.replace("%20", " "), title.strip()))
    return found


def logo() -> str:
    """The hoop in the site's top bar (partials/header.html)."""
    with open(os.path.join(REPO_ROOT, "partials", "header.html"), encoding="utf-8") as f:
        return re.search(r"<svg class=\"bar-logo\".*?</svg>", f.read(), re.S).group(0)


def browser() -> str:
    for path in BROWSERS:
        if os.path.exists(path):
            return path
    print("[FAIL] No Chrome or Edge found to draw the pictures")
    sys.exit(1)


def draw(exe: str, out_path: str, title: str, size: int) -> None:
    title = re.sub(r"(\S+-\S+)", r'<span style="white-space: nowrap">\1</span>', title)  # no break at a hyphen
    page = TEMPLATE.format(w=WIDTH, h=HEIGHT, title=title, size=size, logo=logo())
    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, "card.html")
        with open(src, "w", encoding="utf-8") as f:
            f.write(page)
        shot = os.path.join(tmp, "card.png")
        subprocess.run([exe, "--headless", "--disable-gpu", "--hide-scrollbars", "--force-device-scale-factor=1",
                        "--no-first-run", "--no-default-browser-check", f"--user-data-dir={os.path.join(tmp, 'profile')}",
                        f"--window-size={WIDTH},{HEIGHT}", "--virtual-time-budget=8000",
                        f"--screenshot={shot}", "file:///" + src.replace("\\", "/")],
                       check=True, capture_output=True, timeout=120)
        if not os.path.exists(shot):
            print(f"[FAIL] {os.path.basename(out_path)}: Chrome made no picture")
            sys.exit(1)
        tmp_out = out_path + ".tmp"
        with open(shot, "rb") as a, open(tmp_out, "wb") as b:
            b.write(a.read())
        os.replace(tmp_out, out_path)
    print(f"[OK]   images/share/{os.path.basename(out_path)}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Make the link preview pictures for the site and each article.")
    ap.add_argument("--only", help="make one picture: 'site', or an article's page (e.g. 'wemby off ball.html')")
    args = ap.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)
    exe = browser()
    cards = [("site", "site.png", SITE_TITLE)]
    for page, title in articles():
        cards.append((page, share_name(page), title))
    if args.only:
        cards = [c for c in cards if c[0] == args.only]
        if not cards:
            print(f"[FAIL] No picture called {args.only}: use 'site' or a page listed in insights.html")
            sys.exit(1)
    for _, name, title in cards:
        size = 100 if len(html.unescape(title)) <= 32 else 88
        draw(exe, os.path.join(OUT_DIR, name), title, size)


if __name__ == "__main__":
    main()
