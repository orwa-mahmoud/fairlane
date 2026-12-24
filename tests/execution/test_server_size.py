"""The size and the use of a server are read from the files that Linux keeps."""

from pathlib import Path

import pytest

from fairlane.infrastructure.server import cgroups
from fairlane.infrastructure.server.size import MEBIBYTE, server_cpu_millicores, server_memory

GIBIBYTE = 1024 * MEBIBYTE


def system(folder: Path, *, groups: str, mounts: str, files: dict[str, str]) -> Path:
    texts = {"proc/self/cgroup": groups, "proc/self/mountinfo": mounts, **files}
    for name, text in texts.items():
        file = folder / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text and f"{text}\n")
    return folder


SECOND = "30 23 0:26 / /sys/fs/cgroup ro,nosuid - cgroup2 cgroup ro,nsdelegate"


def test_container_with_a_limit_has_that_size(tmp_path: Path) -> None:
    root = system(
        tmp_path,
        groups="0::/",
        mounts=f"22 1 0:20 / /proc rw - proc proc rw\n{SECOND}",
        files={
            "sys/fs/cgroup/cpu.max": "200000 100000",
            "sys/fs/cgroup/memory.max": str(4 * GIBIBYTE),
            "sys/fs/cgroup/memory.current": str(3 * GIBIBYTE),
            "sys/fs/cgroup/memory.stat": f"anon {GIBIBYTE}\ninactive_file {GIBIBYTE}\n"
            f"active_file {GIBIBYTE // 2}\nslab_reclaimable {GIBIBYTE // 4}",
        },
    )
    memory = cgroups.limited_memory(root)
    assert cgroups.limited_cpu(root) == 2000
    assert memory is not None
    assert (memory.total, memory.in_use()) == (4 * GIBIBYTE, GIBIBYTE + GIBIBYTE // 4)


def test_smallest_limit_of_the_groups_around_it_counts(tmp_path: Path) -> None:
    root = system(
        tmp_path,
        groups="0::/apps.slice/worker.service",
        mounts=SECOND,
        files={
            "sys/fs/cgroup/apps.slice/cpu.max": "150000 100000",
            "sys/fs/cgroup/apps.slice/memory.max": str(GIBIBYTE),
            "sys/fs/cgroup/apps.slice/worker.service/cpu.max": "max 100000",
            "sys/fs/cgroup/apps.slice/worker.service/memory.max": str(2 * GIBIBYTE),
        },
    )
    memory = cgroups.limited_memory(root)
    assert cgroups.limited_cpu(root) == 1500
    assert memory is not None
    assert memory.total == GIBIBYTE


def test_first_version_of_the_files_is_read_too(tmp_path: Path) -> None:
    root = system(
        tmp_path,
        groups="5:cpu,cpuacct:/docker/abc\n4:memory:/docker/abc\n0::/system.slice",
        mounts="40 30 0:30 /docker/abc /sys/fs/cgroup/cpu,cpuacct ro - cgroup cgroup rw,cpu,cpuacct"
        "\n41 30 0:31 /docker/abc /sys/fs/cgroup/memory ro - cgroup cgroup rw,memory",
        files={
            "sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us": "50000",
            "sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us": "100000",
            "sys/fs/cgroup/memory/memory.limit_in_bytes": str(GIBIBYTE),
            "sys/fs/cgroup/memory/memory.usage_in_bytes": str(GIBIBYTE // 2),
            "sys/fs/cgroup/memory/memory.stat": f"cache 1\ntotal_inactive_file {GIBIBYTE // 8}\n"
            f"total_active_file {GIBIBYTE // 8}",
        },
    )
    memory = cgroups.limited_memory(root)
    assert cgroups.limited_cpu(root) == 500
    assert memory is not None
    assert (memory.total, memory.in_use()) == (GIBIBYTE, GIBIBYTE // 4)


@pytest.mark.parametrize(
    ("groups", "mounts", "files"),
    [
        (
            "0::/",
            SECOND,
            {"sys/fs/cgroup/cpu.max": "max 100000", "sys/fs/cgroup/memory.max": "max"},
        ),
        ("0::/", SECOND, {"sys/fs/cgroup/cgroup.procs": "1"}),
        ("", "", {}),
    ],
    ids=["no limit", "not limited by these files", "a system without groups"],
)
def test_no_limit_leaves_the_size_of_the_computer(
    tmp_path: Path, groups: str, mounts: str, files: dict[str, str]
) -> None:
    root = system(tmp_path, groups=groups, mounts=mounts, files=files)
    assert (cgroups.limited_cpu(root), cgroups.limited_memory(root)) == (None, None)


@pytest.mark.parametrize("mounts", ["", SECOND], ids=["not mounted", "group not visible"])
def test_limit_that_may_exist_unseen_is_an_error(tmp_path: Path, mounts: str) -> None:
    root = system(tmp_path, groups="0::/kubepods/pod1", mounts=mounts, files={})
    with pytest.raises(OSError, match="kubepods/pod1"):
        cgroups.limited_cpu(root)
    with pytest.raises(OSError, match="kubepods/pod1"):
        cgroups.limited_memory(root)


def test_this_computer_says_its_size_and_its_use() -> None:
    memory = server_memory()
    assert 0 < memory.in_use_mib() < memory.total_mib
    assert server_cpu_millicores() > 0
