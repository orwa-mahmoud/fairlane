"""Draw the pictures of the documentation.

uv run --locked python -m tools.figures docs/images

All pictures share one size, so a page can keep their place free while they load.
"""

import sys
from collections.abc import Iterable
from html import escape
from pathlib import Path
from typing import Final

WIDTH: Final = 600
HEIGHT: Final = 400

PANEL: Final = "#0d1c16"
INK: Final = "#e6f0ea"
QUIET: Final = "#93aca0"
LINE: Final = "#21392e"
WAITING: Final = "#b98f35"


def text(
    x: float, y: float, words: str, *, size: int = 16, color: str = INK, more: str = ""
) -> str:
    return (
        f'<text x="{x:g}" y="{y:g}" font-size="{size}" fill="{color}"{more}>{escape(words)}</text>'
    )


def block(x: float, y: float, width: float, height: float, color: str) -> str:
    return (
        f'<rect x="{x:g}" y="{y:g}" width="{width:g}" height="{height:g}" rx="4" fill="{color}"/>'
    )


def picture(title: str, below: str, parts: Iterable[str]) -> str:
    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {HEIGHT}" '
        f'width="{WIDTH}" height="{HEIGHT}" role="img" font-family="system-ui, sans-serif">',
        f"<title>{escape(title)}</title>",
        f'<rect width="{WIDTH}" height="{HEIGHT}" rx="10" fill="{PANEL}"/>',
        text(24, 38, title, size=19, more=' font-weight="600"'),
        text(24, 62, below, size=15, color=QUIET),
        *parts,
        "</svg>",
    ]
    return "\n".join(lines) + "\n"


def turns() -> str:
    """Draw the same thirteen jobs on three slots, first by arrival and then in turns."""
    slots, left, step, wide, high = 3, 24, 108, 102, 24
    acme, globex = "acme", "globex"
    by_arrival = [acme] * 12 + [globex]
    in_turns = [acme] * 3 + [globex] + [acme] * 9
    parts = []
    for top, heading, order in (
        (106, "By arrival: globex waits for the whole backlog", by_arrival),
        (250, "In turns: globex gets the next free slot", in_turns),
    ):
        parts.append(text(left, top, heading, more=' font-weight="600"'))
        for number, tenant in enumerate(order):
            x = left + step * (number // slots)
            y = top + 14 + (high + 6) * (number % slots)
            parts.append(block(x, y, wide, high, WAITING if tenant == globex else LINE))
            color = PANEL if tenant == globex else QUIET
            middle = ' text-anchor="middle" font-weight="600"'
            parts.append(text(x + wide / 2, y + 17, tenant, size=14, color=color, more=middle))
    parts.append(
        text(left, 380, "Three slots, one row each. Time runs to the right.", size=14, color=QUIET)
    )
    return picture(
        "One job of globex behind twelve of acme", "An illustration, not a measurement", parts
    )


def figures() -> dict[str, str]:
    """Return every picture by its file name."""
    return {"turns.svg": turns()}


def main() -> None:
    for name, drawing in figures().items():
        (Path(sys.argv[1]) / name).write_text(drawing)


if __name__ == "__main__":
    main()
