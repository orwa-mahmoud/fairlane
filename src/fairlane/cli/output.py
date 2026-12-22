"""Turns documents into JSON and short text."""

import json
from collections.abc import Sequence

from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.sdk.documents import Document


def as_json(value: object) -> str:
    return json.dumps(value, indent=2, ensure_ascii=False)


def details(document: Document) -> str:
    """One line per field that has a value."""
    shown = {name: value for name, value in document.items() if value not in (None, "", [])}
    width = max(map(len, shown), default=0)
    return "\n".join(f"{name:<{width}}  {_text(value)}" for name, value in shown.items())


def table(documents: Sequence[Document], columns: Sequence[str]) -> str:
    """Aligned columns under their names, or a plain sentence when there is nothing."""
    if not documents:
        return "Nothing found."
    rows = [list(columns), *([_text(doc[name]) for name in columns] for doc in documents)]
    widths = [max(len(row[index]) for row in rows) for index in range(len(columns))]
    return "\n".join(
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
        for row in rows
    )


def load_text(used: Resources, usable: Resources) -> str:
    return ", ".join(
        f"{used.amount(d)}/{usable.amount(d)} {d.value}" for d in Dimension if usable.amount(d)
    )


def _text(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, list):
        return ",".join(map(str, value))
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False)
    return str(value)
