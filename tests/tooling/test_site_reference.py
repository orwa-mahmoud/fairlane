"""The website never shows a reference that differs from the package."""

import json
from pathlib import Path

from tools.site_reference import document

PUBLISHED = Path(__file__).parents[2] / "website/src/data/reference.json"


def test_published_reference_matches_the_package() -> None:
    assert json.loads(PUBLISHED.read_text()) == document(), (
        "Run: uv run --locked python -m tools.site_reference website/src/data/reference.json"
    )
