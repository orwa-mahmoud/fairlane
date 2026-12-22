"""The pictures of the documentation are the ones that the code draws."""

from pathlib import Path

import pytest

from tools.figures import figures

DOCUMENTS = Path(__file__).parents[2] / "docs"


@pytest.mark.parametrize(("name", "drawing"), figures().items())
def test_published_picture_is_up_to_date(name: str, drawing: str) -> None:
    assert (DOCUMENTS / "images" / name).read_text(encoding="utf-8") == drawing, (
        "Run: uv run --locked python -m tools.figures docs/images"
    )
