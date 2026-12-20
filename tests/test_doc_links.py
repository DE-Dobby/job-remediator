"""Check relative files and Markdown heading links in the project guides."""
import pathlib
import re

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
DOCS = [ROOT / n for n in ("README.md", "CHANGELOG.md", "CONTRIBUTING.md", "SECURITY.md")]
DOCS += sorted((ROOT / "docs").glob("*.md"))
LINK = re.compile(r"\]\(([^)\s]+)\)")


def test_guide_index_covers_all_guides():
    index = ROOT / "docs" / "README.md"
    guides = {path.name for path in index.parent.glob("*.md") if path != index}
    links = {url.partition("#")[0] for url in LINK.findall(index.read_text(encoding="utf-8"))}
    assert not guides - links, f"Missing from docs/README.md: {sorted(guides - links)}"


def _anchors(path):
    """GitHub-style anchors for the ATX headings used in these guides."""
    anchors = set()
    fence = None
    for line in path.read_text(encoding="utf-8").splitlines():
        if fence:
            if line.strip() == fence:
                fence = None
        elif block := re.match(r"^ {0,3}(`{3,}|~{3,})", line):
            fence = block[1]
        elif heading := re.match(r"^ {0,3}#{1,6}\s+(.+)", line):
            slug = re.sub(r"[^\w -]", "", heading[1].strip().lower()).replace(" ", "-")
            anchor = slug
            suffix = 1
            while anchor in anchors:
                anchor = f"{slug}-{suffix}"
                suffix += 1
            anchors.add(anchor)
    return anchors


@pytest.mark.parametrize("doc", DOCS, ids=lambda p: str(p.relative_to(ROOT)))
def test_relative_links_exist(doc):
    if not doc.exists():
        pytest.skip("not in this checkout")
    for target in LINK.findall(doc.read_text(encoding="utf-8")):
        if re.match(r"[a-z]+:", target):
            continue
        name, _, anchor = target.partition("#")
        path = (doc.parent / name).resolve() if name else doc
        assert path.exists(), f"{doc.name}: broken link {target}"
        if anchor and path.suffix == ".md":
            assert anchor in _anchors(path), f"{doc.name}: broken heading link {target}"
