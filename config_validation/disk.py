"""A small volume for the disk-space cases: a disk image mounted at /Volumes/cvdisk. The worker
of lane 3 (cluster.SMALL_DISK_LANE) is started with SPARK_LOCAL_DIRS on it, so the shuffle and
spill files of its executors are written there and a job that writes more than the image
holds fails with "No space left on device". (A job's own spark.local.dir does not move them in
Standalone: the worker creates the executors' directories.)

    python -m config_validation.disk attach     # 400 MB image under $CV_DATA/disk
    python -m config_validation.disk clear      # empty it between runs
    python -m config_validation.disk detach     # unmount; the image file is deleted
"""
from __future__ import annotations

import pathlib
import shutil
import subprocess
import sys

from config_validation import harness as h

IMAGE = h.DATA / "disk" / "cvdisk.dmg"
MOUNT = pathlib.Path("/Volumes/cvdisk")


def attach(size_mb: int = 400) -> None:
    IMAGE.parent.mkdir(parents=True, exist_ok=True)
    if not MOUNT.exists():
        subprocess.run(["hdiutil", "create", "-size", f"{size_mb}m", "-fs", "Case-sensitive APFS",
                        "-volname", "cvdisk", "-attach", str(IMAGE)], check=True,
                       stdout=subprocess.DEVNULL)


LOCAL = MOUNT / "local"


def clear() -> None:
    """Empty the local directory (a JVM that died of a full disk leaves its files)."""
    shutil.rmtree(LOCAL, ignore_errors=True)
    LOCAL.mkdir(parents=True, exist_ok=True)


def detach() -> None:
    if MOUNT.exists():
        subprocess.run(["hdiutil", "detach", str(MOUNT), "-force"], check=False,
                       stdout=subprocess.DEVNULL)
    IMAGE.unlink(missing_ok=True)


if __name__ == "__main__":
    {"attach": attach, "clear": clear, "detach": detach}[sys.argv[1]]()
