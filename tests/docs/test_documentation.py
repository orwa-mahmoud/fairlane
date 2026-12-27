"""The documentation points at things that exist, and its examples run."""

import os
import re
import subprocess
import sys
from dataclasses import fields
from pathlib import Path

import pytest

from fairlane import Settings
from support.processes import OWN_GROUP, STOP_SIGNAL

ROOT = Path(__file__).parents[2]
DOCUMENTS = sorted([*ROOT.glob("*.md"), *ROOT.glob("docs/**/*.md")])
LINK = re.compile(r"\[[^\]]+\]\(([^)\s]+)\)")


def anchors(document: Path) -> set[str]:
    """Return the anchors that a Markdown viewer gives to a document's headings."""
    headings = re.findall(r"^#+ (.+)$", document.read_text(encoding="utf-8"), flags=re.MULTILINE)
    return {re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-") for heading in headings}


@pytest.mark.parametrize("document", DOCUMENTS, ids=lambda path: path.name)
def test_internal_links_lead_somewhere(document: Path) -> None:
    broken = []
    for target in LINK.findall(document.read_text(encoding="utf-8")):
        if target.startswith(("http://", "https://", "mailto:")):
            continue
        name, _, anchor = target.partition("#")
        file = document.parent / name if name else document
        if not file.exists() or (anchor and anchor not in anchors(file)):
            broken.append(target)
    assert broken == []


def test_readme_links_work_outside_the_repository() -> None:
    """The package index shows the README too, and has none of the files beside it."""
    links = LINK.findall((ROOT / "README.md").read_text(encoding="utf-8"))
    assert [link for link in links if not link.startswith(("https://", "#"))] == []


def code_block(document: str, language: str, containing: str) -> str:
    blocks = re.findall(
        rf"```{language}\n(.*?)```", (ROOT / document).read_text(encoding="utf-8"), re.DOTALL
    )
    (block,) = [block for block in blocks if containing in block]
    return str(block)


def run(*command: str, folder: Path, variables: dict[str, str] | None = None) -> str:
    return subprocess.run(
        command,
        cwd=folder,
        env=os.environ | (variables or {}),
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    ).stdout


def test_readme_quickstart_works_as_written(tmp_path: Path) -> None:
    (tmp_path / "app.py").write_text(code_block("README.md", "python", "async def main"))
    exported = code_block("README.md", "sh", "export").split("export ")[1].strip()
    name, _, url = exported.partition("=")
    variables = {name: url}
    fairlane = str(Path(sys.executable).with_name("fairlane"))

    job_id = run(sys.executable, "app.py", folder=tmp_path, variables=variables).strip()
    again = run(sys.executable, "app.py", folder=tmp_path, variables=variables).strip()
    assert again == job_id

    worker = subprocess.Popen(
        [fairlane, *code_block("README.md", "sh", "fairlane worker").split()[1:]],
        cwd=tmp_path,
        env=os.environ | variables,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        creationflags=OWN_GROUP,
    )
    try:
        run(
            fairlane,
            "wait",
            job_id,
            "--tenant",
            "acme",
            "--timeout",
            "30",
            folder=tmp_path,
            variables=variables,
        )
    finally:
        worker.send_signal(STOP_SIGNAL)
        worker.communicate(timeout=30)
    assert worker.returncode == 0

    show = code_block("README.md", "sh", "fairlane show").replace("JOB_ID", job_id).split()[1:]
    shown = run(fairlane, *show, folder=tmp_path, variables=variables)
    assert "Hello, Ada!" in shown


@pytest.mark.parametrize(
    ("example", "expected"),
    [
        (
            "transaction.py",
            ["rolled back: None", "first job: True", "Confirmed order 2 of 1"],
        ),
        (
            "recovery.py",
            [
                "failed: JobFailedError: the printer is out of paper",
                "after the retry: succeeded",
                "uncertain: Outcome unknown during step 'send'",
                "after resolving: succeeded, letters sent: 1",
            ],
        ),
        ("tenants.py", ["globex: 1 job finished after 0.", "of 100 jobs still wait"]),
        ("progress.py", ["% Read page ", 'succeeded: "Read 12 pages"']),
        (
            "without_tenants.py",
            [
                "without a tenant: clean-files\n",
                "of acme: report\n",
                "of user-17: report\n",
                "asked for without its tenant: None",
            ],
        ),
        ("reports.py", ["reply after 0.", "report: succeeded", 'kind="reply"']),
    ],
)
def test_example_shows_what_it_promises(example: str, expected: list[str], tmp_path: Path) -> None:
    output = run(sys.executable, str(ROOT / "examples" / example), folder=tmp_path)
    for text in expected:
        assert text in output


def test_first_bridge_works_as_written(tmp_path: Path) -> None:
    (tmp_path / "app.py").write_text(code_block("docs/brokers.md", "python", "asyncio.run"))
    printed = run(sys.executable, "app.py", folder=tmp_path).splitlines()
    assert printed == ["Invoice for order 4711 of acme", "['invoice.succeeded']"]


def test_settings_table_matches_the_settings() -> None:
    rows = re.findall(
        r"\| `FAIRLANE_(\w+)` \| ([^|]+) \|",
        (ROOT / "docs/workers.md").read_text(encoding="utf-8"),
    )
    defaults = Settings()
    expected = {each.name: getattr(defaults, each.name) for each in fields(Settings)}
    expected["jobs_at_once"] = defaults.capacity.total.tasks
    assert {name.lower(): value for name, value in rows} == {
        name: _as_written(value) for name, value in expected.items()
    }


def _as_written(value: object) -> str:
    if value is None or value == "":
        return "not set"
    return f"{value:g}" if isinstance(value, float) else str(value).lower()
