"""Render a design Markdown file to a standalone HTML page.

Usage:  python3 build_html.py 01-use-cases.md 01-use-cases.html
Needs:  the `markdown` package (pip install markdown). Nothing else.
The Markdown file is the source of truth; never edit the HTML by hand.
"""

import html
import re
import sys

import markdown

src, dst = sys.argv[1], sys.argv[2]
text = open(src, encoding="utf-8").read()

md = markdown.Markdown(
    extensions=["tables", "fenced_code", "toc", "sane_lists"],
    extension_configs={"toc": {"toc_depth": "2-3"}},
)
body = md.convert(text)
toc = md.toc

title = re.search(r"^# (.+)$", text, re.MULTILINE).group(1)

# Map "UC-NN" -> heading anchor, then link bare mentions outside headings, code and tags.
anchors = {}
for m in re.finditer(r'<h3 id="([^"]+)">(UC-\d+)\b', body):
    anchors[m.group(2)] = m.group(1)
for m in re.finditer(r'<h3 id="([^"]+)">(G\d+)\b', body):
    anchors[m.group(2)] = m.group(1)

parts = re.split(r"(<[^>]+>)", body)
out, skip = [], 0
for part in parts:
    if part.startswith("<"):
        tag = re.match(r"</?(\w+)", part)
        name = tag.group(1).lower() if tag else ""
        closing = part.startswith("</")
        if name in ("h1", "h2", "h3", "code", "pre", "a"):
            skip += -1 if closing else 1
            skip = max(skip, 0)
        out.append(part)
    elif skip:
        out.append(part)
    else:
        out.append(
            re.sub(
                r"\bUC-(\d+)\b",
                lambda m: (
                    f'<a class="uc" href="#{anchors[m.group(0)]}">{m.group(0)}</a>'
                    if m.group(0) in anchors
                    else m.group(0)
                ),
                part,
            )
        )
body = "".join(out)

# Mark "Observed gaps" and "[checked]" so they stand out.
body = body.replace(
    "<strong>Observed gaps:</strong>", '<strong class="gap">Observed gaps:</strong>'
)
body = body.replace(
    "<strong>[checked]</strong>", '<span class="chk">checked in source</span>'
)
body = body.replace("**[checked]**", '<span class="chk">checked in source</span>')
body = re.sub(
    r"(<h3[^>]*>[^<]*?)\s*\*\*\[checked\]\*\*",
    r'\1 <span class="chk">checked in source</span>',
    body,
)
body = re.sub(
    r"(<h3[^>]*>[^<]*?)\s*<strong>\[checked\]</strong>",
    r'\1 <span class="chk">checked in source</span>',
    body,
)

page = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{html.escape(title)}</title>
<style>
:root {{
  --bg:#fbfaf7; --fg:#1f2328; --muted:#5b6470; --line:#dcd8cf; --card:#fff;
  --accent:#9a3412; --accent-soft:#fdf0e6; --gap:#b42318; --gap-soft:#fdecea; --ok:#146c43; --ok-soft:#e6f4ec;
  --code:#f3f1ec;
}}
@media (prefers-color-scheme: dark) {{
  :root {{ --bg:#17181a; --fg:#e6e3dc; --muted:#a09b90; --line:#33322e; --card:#1e1f21;
    --accent:#f0a36b; --accent-soft:#2b2119; --gap:#f1998f; --gap-soft:#2c1a18; --ok:#7bd1a3; --ok-soft:#14261d; --code:#26272a; }}
}}
* {{ box-sizing:border-box; }}
body {{ margin:0; background:var(--bg); color:var(--fg);
  font:16px/1.6 -apple-system, "Segoe UI", Roboto, "Helvetica Neue", sans-serif; }}
.wrap {{ display:grid; grid-template-columns:290px minmax(0,1fr); gap:40px; max-width:1320px; margin:0 auto; padding:28px 24px 80px; }}
nav {{ position:sticky; top:16px; align-self:start; max-height:calc(100vh - 32px); overflow:auto;
  border-right:1px solid var(--line); padding-right:16px; font-size:13.5px; }}
nav strong {{ display:block; margin-bottom:8px; color:var(--muted); text-transform:uppercase; letter-spacing:.06em; font-size:11.5px; }}
nav ul {{ list-style:none; margin:0; padding-left:0; }}
nav ul ul {{ padding-left:12px; border-left:1px solid var(--line); margin:2px 0 6px 4px; }}
nav li {{ margin:1px 0; }}
nav a {{ color:var(--fg); text-decoration:none; display:block; padding:1px 4px; border-radius:4px; }}
nav a:hover {{ background:var(--accent-soft); color:var(--accent); }}
main {{ min-width:0; }}
h1 {{ font-size:2rem; line-height:1.2; margin:.2em 0 .4em; }}
h2 {{ font-size:1.45rem; margin:2.2em 0 .6em; padding-bottom:.25em; border-bottom:2px solid var(--line); }}
h3 {{ font-size:1.12rem; margin:2em 0 .5em; padding:.45em .7em; background:var(--card);
  border:1px solid var(--line); border-left:4px solid var(--accent); border-radius:6px; scroll-margin-top:12px; }}
h4 {{ font-size:1rem; margin:1.4em 0 .3em; color:var(--muted); }}
p, li {{ max-width:78ch; }}
a {{ color:var(--accent); }}
a.uc {{ text-decoration:none; font-weight:600; font-variant-numeric:tabular-nums; border-bottom:1px dotted var(--accent); }}
code {{ background:var(--code); padding:.08em .35em; border-radius:4px; font:0.9em ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }}
pre {{ background:var(--code); padding:12px 14px; border-radius:8px; overflow:auto; border:1px solid var(--line); }}
pre code {{ background:none; padding:0; }}
table {{ border-collapse:collapse; width:100%; margin:1em 0; font-size:14.5px; background:var(--card);
  border:1px solid var(--line); border-radius:8px; display:block; overflow-x:auto; }}
th, td {{ border:1px solid var(--line); padding:6px 10px; text-align:left; vertical-align:top; }}
th {{ background:var(--accent-soft); font-weight:650; white-space:nowrap; }}
td code {{ white-space:nowrap; }}
ul, ol {{ padding-left:1.4em; }}
li > ul, li > ol {{ margin:.25em 0; }}
strong.gap {{ color:var(--gap); }}
.chk {{ font-size:.7rem; font-weight:700; letter-spacing:.04em; text-transform:uppercase; color:var(--ok);
  background:var(--ok-soft); padding:2px 7px; border-radius:99px; vertical-align:middle; margin-left:6px; white-space:nowrap; }}
.banner {{ background:var(--accent-soft); border:1px solid var(--line); border-left:4px solid var(--accent);
  padding:10px 14px; border-radius:6px; margin:0 0 1.2em; font-size:14.5px; }}
@media (max-width:900px) {{ .wrap {{ grid-template-columns:1fr; }} nav {{ position:static; max-height:none; border-right:0;
  border-bottom:1px solid var(--line); padding-bottom:12px; }} }}
@media print {{ nav {{ display:none; }} .wrap {{ display:block; }} h3 {{ break-after:avoid; }} body {{ background:#fff; color:#000; }} }}
</style>
</head>
<body>
<div class="wrap">
<nav><strong>Contents</strong>{toc}</nav>
<main>
<div class="banner">Generated from <code>{html.escape(src)}</code> by <code>build_html.py</code>. Edit the Markdown, not this page.</div>
{body}
</main>
</div>
</body>
</html>
"""
open(dst, "w", encoding="utf-8").write(page)
print("wrote", dst, len(page), "bytes; uc anchors:", len(anchors))
