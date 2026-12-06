"""Every relative link in README.md and docs/*.md points at a file that exists (M15).

Anchors are optional: `file.md#section` is checked for the file only. Links inside fenced code
blocks and inline code, absolute URLs, `mailto:` and pure `#anchor` links are skipped. Links in
HTML comments (the owner's video and screenshot placeholders) are skipped too: they name files
that do not exist until the owner adds them.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
DOCS = [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]
LINK = re.compile(r"(?<!\!)\[[^\]\n]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)|!\[[^\]\n]*\]\(([^)\s]+)\)")


def links(text: str) -> list[str]:
    text = re.sub(r"<!--.*?-->", "", text, flags=re.S)
    text = re.sub(r"^(```|~~~).*?^\1", "", text, flags=re.S | re.M)
    text = re.sub(r"`[^`\n]*`", "", text)
    return [a or b for a, b in LINK.findall(text)]


def broken(path: Path, text: str) -> list[str]:
    out = []
    for target in links(text):
        if re.match(r"^([a-z][a-z0-9+.-]*:|#)", target, re.I):
            continue
        rel = target.split("#", 1)[0]
        if rel and not (path.parent / rel).exists():
            out.append(target)
    return out


@pytest.mark.parametrize("path", DOCS, ids=lambda p: str(p.relative_to(ROOT)))
def test_every_relative_link_resolves(path: Path) -> None:
    assert broken(path, path.read_text()) == []


def test_the_checker_finds_a_broken_link_and_skips_urls_anchors_code_and_comments(
    tmp_path: Path,
) -> None:
    (tmp_path / "there.md").write_text("x")
    text = (
        "[ok](there.md#a) [bad](gone.md) [url](https://x.org/a.md) [anchor](#top) "
        "`[code](nope.md)` <!-- ![shot](media/later.png) -->\n```\n[fence](nope2.md)\n```\n"
        "![img](missing.png)"
    )
    assert broken(tmp_path / "a.md", text) == ["gone.md", "missing.png"]


def test_the_docs_set_is_not_empty() -> None:
    assert ROOT / "README.md" in DOCS and len(DOCS) > 10
