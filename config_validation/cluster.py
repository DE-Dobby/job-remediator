"""A Spark Standalone master and one worker on this machine, from the pip pyspark.

`local-cluster` ignores --executor-memory (its third argument is the executor heap), so
the runs use a real Standalone master instead. One cluster per "lane"; lanes can run in
parallel. start(lane) -> master URL; stop(lane).

    python -m config_validation.cluster start 0 1      # two lanes
    python -m config_validation.cluster stop 0 1
"""
from __future__ import annotations

import os
import pathlib
import subprocess
import sys
import time

from config_validation import harness as h

WORKER_CORES, WORKER_MEM = 4, "12g"
# The lane whose worker keeps its executors' shuffle and spill files on a small volume (a disk
# image made by `disk.py attach`): the disk-space cases run there
SMALL_DISK_LANE = 3


def _paths(lane: int):
    d = h.DATA / "cluster" / f"lane{lane}"
    return d, 7077 + lane * 10, 8080 + lane * 10


def url(lane: int) -> str:
    return f"spark://127.0.0.1:{_paths(lane)[1]}"


def _env(lane: int) -> dict:
    d, _, _ = _paths(lane)
    e = h.env()
    e.update(SPARK_LOCAL_IP="127.0.0.1", SPARK_WORKER_DIR=str(d / "work"),
             SPARK_LOG_DIR=str(d / "logs"), SPARK_PID_DIR=str(d / "pids"))
    if lane == SMALL_DISK_LANE:
        from config_validation import disk
        disk.clear()
        e["SPARK_LOCAL_DIRS"] = str(disk.LOCAL)       # the worker makes its executors' dirs here
    return e


def start(lane: int) -> str:
    d, port, web = _paths(lane)
    for sub in ("work", "logs", "pids"):
        (d / sub).mkdir(parents=True, exist_ok=True)
    e = _env(lane)
    cls = "org.apache.spark.deploy"
    subprocess.Popen([f"{h.SPARK_HOME}/bin/spark-class", f"{cls}.master.Master", "--host",
                      "127.0.0.1", "--port", str(port), "--webui-port", str(web)],
                     stdout=open(d / "logs/master.log", "w"), stderr=subprocess.STDOUT, env=e,
                     start_new_session=True)
    time.sleep(4)
    subprocess.Popen([f"{h.SPARK_HOME}/bin/spark-class", f"{cls}.worker.Worker",
                      f"spark://127.0.0.1:{port}", "--cores", str(WORKER_CORES), "--memory",
                      WORKER_MEM, "--port", str(port + 1), "--webui-port", str(web + 1)],
                     stdout=open(d / "logs/worker.log", "w"), stderr=subprocess.STDOUT, env=e,
                     start_new_session=True)
    time.sleep(4)
    return url(lane)


def start_history(lane: int) -> str:
    d = h.DATA / "cluster" / f"history{lane}"
    d.mkdir(parents=True, exist_ok=True)
    h.events_dir(lane).mkdir(parents=True, exist_ok=True)
    e = h.env()
    e.update(SPARK_LOCAL_IP="127.0.0.1", SPARK_DAEMON_MEMORY="512m",
             SPARK_HISTORY_OPTS=f"-Dspark.history.fs.logDirectory=file://{h.events_dir(lane)} "
             f"-Dspark.history.ui.port={18080 + lane} -Dspark.history.fs.update.interval=2s")
    subprocess.Popen([f"{h.SPARK_HOME}/bin/spark-class",
                      "org.apache.spark.deploy.history.HistoryServer"],
                     stdout=open(d / "history.log", "w"), stderr=subprocess.STDOUT, env=e,
                     start_new_session=True)
    return h.history_url(lane)


def stop(lane: int) -> None:
    _, port, _ = _paths(lane)
    subprocess.run(["pkill", "-f", f"deploy.master.Master --host 127.0.0.1 --port {port}"])
    subprocess.run(["pkill", "-f", f"deploy.worker.Worker spark://127.0.0.1:{port}"])


if __name__ == "__main__":
    op, lanes = sys.argv[1], [int(x) for x in sys.argv[2:]] or [0]
    for ln in lanes:
        if op == "stop":              # this lane's History Server only: a run on another lane needs its own
            subprocess.run(["pkill", "-f", f"history.ui.port={18080 + ln} "])
        if op == "start":
            print(start_history(ln))
        print(start(ln) if op == "start" else stop(ln))
