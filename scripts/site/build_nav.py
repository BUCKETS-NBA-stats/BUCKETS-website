"""
scripts/site/build_nav.py

Copies the parts every page shares into each page: the head lines (partials/head.html: viewport, tab
icon, link preview text and picture, the shared styles), the bar at the top (partials/header.html: the four
sections, player search and the stats pages) and the footer (partials/footer.html, with the script that
runs the bar). Each page holds a copy between markers, so the pages stay plain HTML that works without
a build step:

    <!-- site-head -->     ... <!-- /site-head -->       just before </head>
    <!-- site-header -->   ... <!-- /site-header -->     first thing in <body>
    <!-- site-footer -->   ... <!-- /site-footer -->     after the page's content, before its scripts

In the head, {{page_title}} becomes the page's own <title> without " | Creating Buckets", and {{share_image}} the
page's link preview picture: images/share/<page>.png (its file name, spaces as hyphens) if there is one,
else images/share/site.png. scripts/site/build_share_images.py makes those pictures. An article with a
byline (<span class="article-author">Name</span>, outside the cards' <p class="article-date">) also gets
<meta name="author" content="Name" /> in its head.

To change the menu (for example, to add a stats page), edit the partial and rerun:

    python scripts/site/build_nav.py

A new page: copy the three marker pairs from any page (empty is fine), set <body data-section="..."> to
stats, insights, guide or about, and run this script. A new article needs no menu change: add it
to insights.html (and to the featured article on index.html if it's the newest), run
build_share_images.py for its preview picture, then run this script. Give the article and its cards a
byline the way the current ones have it, so the author shows on the page, on the cards and in the head:

    insights.html and index.html:  <p class="article-date">By <span class="article-author">Name</span> &middot; <time ...>...</time></p>
    the article, under its title:  <p><i>By <span class="article-author">Name</span> &middot; Month D, YYYY</i></p>

Then tags the pages' style and script links with each file's version (stamp_assets.py), as the
partials' links have none.

--check changes nothing and exits 1 if a published page is missing a marker or its copy is out of date
(tests/test_end_to_end.py, part A).
"""

import argparse
import glob
import html
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from build_publish import OLD_PAGES  # noqa: E402
from stamp_assets import stamp  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PARTS = ["head", "header", "footer"]
INDENT = "\t\t"


def partial(name: str) -> str:
    with open(os.path.join(REPO_ROOT, "partials", name + ".html"), encoding="utf-8") as f:
        return f.read().strip().replace("\r\n", "\n")


def share_image(name: str) -> str:
    """The page's link preview picture: its own in images/share/ if there is one, else the site's."""
    own = re.sub(r"\s+", "-", os.path.splitext(name)[0].strip()) + ".png"
    return own if os.path.exists(os.path.join(REPO_ROOT, "images", "share", own)) else "site.png"


def page_title(page: str) -> str:
    """The page's <title> without the site name after it, for its link preview."""
    m = re.search(r"<title>(.*?)</title>", page, re.S)
    title = m.group(1).strip() if m else "Creating Buckets"
    title = re.sub(r"\s*\|\s*Creating Buckets$", "", title)
    title = re.sub(r"^Creating Buckets\s*\|.*$", "Creating Buckets", title)   # the home page: the name alone
    return html.escape(html.unescape(title), quote=True)


def author_meta(page: str) -> str:
    """An author line for the head if the page has its own byline (<span class="article-author">), else
    nothing. The bylines on the article cards (<p class="article-date">) don't count."""
    own = re.sub(r'<p class="article-date">.*?</p>', "", page, flags=re.S)
    m = re.search(r'<span class="article-author">(.*?)</span>', own, re.S)
    if not m:
        return ""
    author = html.escape(html.unescape(m.group(1).strip()), quote=True)
    return f'\n{INDENT}<meta name="author" content="{author}" />'


def fill(page: str, parts: dict[str, str], name: str = "") -> tuple[str, list[str]]:
    """The page with each marker pair holding its partial, and the markers it lacks."""
    head = (parts["head"].replace("{{page_title}}", page_title(page))
            .replace("{{share_image}}", share_image(name)))
    head = re.sub(r'(<meta name="description"[^\n]*)', lambda m: m.group(1) + author_meta(page), head, count=1)
    parts = dict(parts, head=head)
    missing = []
    for name in PARTS:
        tag = "site-" + name
        pat = re.compile(r"<!-- " + tag + r" -->.*?<!-- /" + tag + r" -->", re.S)
        if not pat.search(page):
            missing.append(tag)
            continue
        block = f"<!-- {tag} -->\n{INDENT}{parts[name]}\n{INDENT}<!-- /{tag} -->"
        page = pat.sub(lambda m: block, page, count=1)
    return page, missing


def main() -> None:
    ap = argparse.ArgumentParser(description="Copy the shared head, top bar and footer into every page.")
    ap.add_argument("--check", action="store_true",
                    help="change nothing; exit 1 if a page is missing a marker or its copy is out of date")
    args = ap.parse_args()

    parts = {name: partial(name) for name in PARTS}
    cache: dict[str, str] = {}
    bad = changed = 0
    for path in sorted(glob.glob(os.path.join(REPO_ROOT, "*.html"))):
        name = os.path.basename(path)
        if name in OLD_PAGES:
            continue
        with open(path, encoding="utf-8", newline="") as f:
            page = f.read()
        crlf = "\r\n" in page
        new, missing = fill(page.replace("\r\n", "\n"), parts, name)
        new, _ = stamp(new, cache)
        if crlf:
            new = new.replace("\n", "\r\n")
        if missing:
            bad += 1
            print(f"[FAIL] {name}: no {', '.join(missing)} markers")
            continue
        if new == page:
            continue
        changed += 1
        if args.check:
            bad += 1
            print(f"[FAIL] {name}: shared head, bar or footer out of date (run scripts/site/build_nav.py)")
            continue
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8", newline="") as f:
            f.write(new)
        os.replace(tmp, path)
        print(f"[OK]   {name}: updated")
    if bad:
        sys.exit(1)
    if args.check:
        print("[OK]   Every page has the current shared head, bar and footer")
    elif not changed:
        print("[OK]   Nothing to change")


if __name__ == "__main__":
    main()
