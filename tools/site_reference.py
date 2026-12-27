"""Write the reference that the website shows, from the code itself.

uv run --locked python -m tools.site_reference website/src/data/reference.json

Names, types and defaults come from the package, and every description from its docstring. A public
name without one is an error.
"""

import argparse
import ast
import inspect
import json
import re
import sys
import textwrap
from collections.abc import Iterator
from dataclasses import MISSING, Field, fields, is_dataclass
from enum import EnumType, StrEnum
from pathlib import Path
from typing import Any

import fairlane
from fairlane import brokers, errors, ui
from fairlane.cli.main import command_parser
from fairlane.configuration.settings import ENVIRONMENT_PREFIX, Settings
from fairlane.domain.jobs.entities import JobSubmission, Lease, Outcome
from fairlane.domain.jobs.registration import JobOptions
from fairlane.domain.schedules.entities import Schedule
from fairlane.domain.schedules.recurrence import Recurrence
from fairlane.domain.scheduling.fit import AskedSize, Suggestion
from fairlane.domain.scheduling.queue_limit import LimitReason, QueueLimit
from fairlane.domain.scheduling.seen import Demand, KindSeen, TimeSeen, WaitingSeen, WorkerSeen
from fairlane.domain.workers import WorkerReport

MODULES = (fairlane, ui, brokers)
"""Where users import from."""
REACHED = (
    JobSubmission,
    Outcome,
    Lease,
    WorkerReport,
    Demand,
    KindSeen,
    TimeSeen,
    WaitingSeen,
    WorkerSeen,
    QueueLimit,
    LimitReason,
    Suggestion,
    AskedSize,
)
"""Types that are not imported by users and that they meet as parts of the public ones."""
HANDED_OUT = ("Client", "JobContext", "ComputeContext")
"""Classes that Fairlane creates, so their constructors are not for callers."""
EXPLAINED_BY: dict[str, tuple[type, ...]] = {
    "Client.enqueue": (JobSubmission,),
    "Client.schedule": (Schedule, Recurrence, JobSubmission),
    "JobRegistry.job": (JobOptions,),
    "JobRegistry.describe": (JobOptions,),
}
"""Types whose fields describe the arguments that a method passes on to them."""
WIDTH = 72
"""The longest call that stays on one line."""

FUNCTION = ast.FunctionDef | ast.AsyncFunctionDef
type Entry = dict[str, Any]


def document() -> Entry:
    public = [getattr(module, name) for module in MODULES for name in module.__all__]
    return {
        "types": [_type(item) for item in (*public, *REACHED) if isinstance(item, type)],
        "functions": [_function(_tree(item), item) for item in public if inspect.isfunction(item)],
        "errors": [_error(item) for item in vars(errors).values() if isinstance(item, type)],
        "commands": list(_commands(command_parser())),
    }


def _type(item: type) -> Entry:
    tree = _tree(item)
    entry: Entry = {"name": item.__name__, "text": _described(item.__name__, tree)}
    if isinstance(item, EnumType):
        texts = _attribute_texts(tree)
        members: Any = item
        entry["members"] = [
            {"name": member.name, "value": member.value, "text": texts[member.name]}
            for member in members
        ]
        return entry
    if is_dataclass(item):
        entry["fields"] = _fields(item, tree)
    methods = [node for node in tree.body if isinstance(node, FUNCTION)]
    for node in methods:
        if node.name != "__init__":
            continue
        entry["attributes"] = [
            {"name": name.removeprefix("self."), "text": text}
            for name, text in _attribute_texts(node).items()
        ]
        if item.__name__ not in HANDED_OUT:
            entry["signature"] = _signature(node, item, name=item.__name__)
    entry["methods"] = [
        _function(node, inspect.getattr_static(item, node.name), owner=item.__name__)
        for node in methods
        if not node.name.startswith("_")
    ]
    return entry


def _fields(item: Any, tree: ast.ClassDef) -> list[Entry]:
    texts = _attribute_texts(tree)
    kinds = {
        node.target.id: _annotation(node.annotation)
        for node in tree.body
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
    }
    result = []
    for field in fields(item):
        if field.name.startswith("_"):
            continue
        entry = {"name": field.name, "type": kinds[field.name], "text": texts.get(field.name)}
        if not entry["text"]:
            raise SystemExit(f"{item.__name__}.{field.name} has no description.")
        if (default := _default(field)) is not None:
            entry["default"] = default
        if item is Settings:
            entry["variable"] = ENVIRONMENT_PREFIX + field.name.upper()
        result.append(entry)
    return result


def _default(field: "Field[Any]") -> str | None:
    if field.default is not MISSING:
        return _shown(field.default)
    if field.default_factory is not MISSING:
        return _shown(field.default_factory())
    return None


def _function(node: Any, item: Any, *, owner: str = "") -> Entry:
    name = f"{owner}.{node.name}" if owner else node.name
    entry: Entry = {"name": node.name, "text": _described(name, node)}
    if isinstance(item, property):
        return entry | {"type": _annotation(node.returns)}
    function = item.__func__ if isinstance(item, classmethod) else item
    shown = name if isinstance(item, classmethod) else node.name
    entry["signature"] = _signature(node, function, name=shown)
    known = {
        field["name"]: field["text"]
        for source in reversed(EXPLAINED_BY.get(name, ()))
        for field in _fields(source, _tree(source))
        if field["name"] != "payload"  # Callers pass an object, which is stored as JSON.
    }
    if arguments := [
        {"name": argument, "text": known[argument]}
        for argument in inspect.signature(function).parameters
        if argument in known
    ]:
        entry["arguments"] = arguments
    return entry


def _signature(node: FUNCTION, item: Any, *, name: str) -> str:
    """Write a call with its types and the defaults it really has."""
    values = inspect.signature(item).parameters
    named = node.args.kwonlyargs
    parts = [
        *(_parameter(argument, values) for argument in node.args.args),
        *([f"*{_parameter(node.args.vararg, values)}"] if node.args.vararg else []),
        *(["*"] if named and not node.args.vararg else []),
        *(_parameter(argument, values) for argument in named),
        *([f"**{_parameter(node.args.kwarg, values)}"] if node.args.kwarg else []),
    ]
    parts = [part for part in parts if part not in ("self", "cls")]
    start = f"{'await ' if isinstance(node, ast.AsyncFunctionDef) else ''}{name}("
    end = f") -> {_annotation(node.returns)}" if name[0].islower() or "." in name else ")"
    line = start + ", ".join(parts) + end
    if len(line) <= WIDTH:
        return line
    return start + "".join(f"\n    {part}," for part in parts) + f"\n{end}"


def _parameter(argument: ast.arg, values: Any) -> str:
    text = argument.arg
    if argument.annotation is not None:
        text += f": {_annotation(argument.annotation)}"
    default = values[argument.arg].default if argument.arg in values else inspect.Parameter.empty
    return text if default is inspect.Parameter.empty else f"{text} = {_shown(default)}"


def _shown(value: Any) -> str:
    """Write a default the way a caller would."""
    if isinstance(value, StrEnum):
        return f"{type(value).__name__}.{value.name}"
    if inspect.isfunction(value):
        return value.__name__
    if is_dataclass(value) and not isinstance(value, type):
        chosen = [
            f"{field.name}={_shown(getattr(value, field.name))}"
            for field in fields(value)
            if getattr(value, field.name) != field.default
        ]
        return f"{type(value).__name__}({', '.join(chosen)})"
    return json.dumps(value) if isinstance(value, str) else repr(value)


def _error(item: type) -> Entry:
    base = item.__mro__[1].__name__
    return {"name": item.__name__, "base": base, "text": _described(item.__name__, _tree(item))}


def _commands(parser: argparse.ArgumentParser, name: str = "fairlane") -> Iterator[Entry]:
    actions = [action for action in parser._actions if not isinstance(action, argparse._HelpAction)]
    options = [action for action in actions if action.nargs != argparse.PARSER]
    yield {
        "name": name,
        "text": [parser.description or ""],
        "options": [_option(name, action) for action in options],
    }
    for action in actions:
        if action.nargs == argparse.PARSER:
            for command, below in dict(action.choices or {}).items():
                yield from _commands(below, f"{name} {command}")


def _option(command: str, action: argparse.Action) -> Entry:
    name = action.option_strings[-1] if action.option_strings else action.metavar or action.dest
    text = action.help or ("print the version" if action.dest == "version" else "")
    if not text:
        raise SystemExit(f"{command} {name} has no description.")
    entry: Entry = {"name": name, "text": text, "required": action.required}
    if action.choices:
        entry["choices"] = [str(choice) for choice in action.choices]
    if action.option_strings and action.nargs != 0:
        entry["value"] = action.metavar or action.dest.upper()
    if action.default not in (None, False, [], argparse.SUPPRESS):
        entry["default"] = str(action.default)
    return entry


def _tree(item: Any) -> Any:
    return ast.parse(textwrap.dedent(inspect.getsource(item))).body[0]


def _described(name: str, node: Any) -> list[str]:
    text = ast.get_docstring(node)
    if not text:
        raise SystemExit(f"{name} has no description.")
    return [re.sub(r"\s+", " ", paragraph) for paragraph in text.split("\n\n")]


def _attribute_texts(node: Any) -> dict[str, str]:
    """Return the string that follows each assignment, which is how attributes are described."""
    texts = {}
    for before, after in zip(node.body, node.body[1:], strict=False):
        if (
            isinstance(before, ast.Assign | ast.AnnAssign)
            and isinstance(after, ast.Expr)
            and isinstance(after.value, ast.Constant)
            and isinstance(after.value.value, str)
        ):
            target = before.targets[0] if isinstance(before, ast.Assign) else before.target
            texts[ast.unparse(target)] = re.sub(r"\s+", " ", after.value.value)
    return texts


def _annotation(node: ast.expr | None) -> str:
    return "None" if node is None else ast.unparse(node).replace("'", "")


def main() -> None:
    Path(sys.argv[1]).write_text(json.dumps(document(), indent=1) + "\n")


if __name__ == "__main__":
    main()
