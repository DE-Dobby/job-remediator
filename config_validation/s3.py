"""A local S3-compatible store with a slow endpoint, for the s3_throttle cases.

SeaweedFS (its S3 gateway, no authentication) runs in Docker on 127.0.0.1:18333. A small TCP
relay on 127.0.0.1:18334 holds every request for `LATENCY_S` seconds before passing it on:
that is the throttling, simulated (a store that answers slowly keeps each pooled connection
busy longer; S3A's `fs.s3a.connection.maximum` then decides whether a reader waits for a free
connection or gives up). The cases read through 18334.

    python -m config_validation.s3 up        # start the store, load the table, start the relay
    python -m config_validation.s3 down      # stop and delete the container, stop the relay
"""
from __future__ import annotations

import asyncio
import os
import pathlib
import signal
import subprocess
import sys
import time

from config_validation import harness as h

NAME = "cv-s3"
IMAGE = "chrislusf/seaweedfs:4.56"
DIRECT, SLOW = 18333, 18334
LATENCY_S = float(os.environ.get("CV_S3_LATENCY", "1.0"))
PIDFILE = h.DATA / "cluster" / "s3relay.pid"
_JARS = pathlib.Path(os.environ.get("CV_JARS", pathlib.Path.home() / ".local/share/job-remediator/k3d-data/jars"))
JARS = ",".join(str(_JARS / j) for j in ("hadoop-aws-3.4.2.jar", "bundle-2.29.52.jar"))


def s3a_conf(port: int, **extra) -> dict:
    """The S3A settings of a case that reads through `port`."""
    c = {"conf.spark.jars": JARS,
         "conf.spark.hadoop.fs.s3a.endpoint": f"http://127.0.0.1:{port}",
         "conf.spark.hadoop.fs.s3a.path.style.access": "true",
         "conf.spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
         "conf.spark.hadoop.fs.s3a.aws.credentials.provider":
             "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider",
         "conf.spark.hadoop.fs.s3a.endpoint.region": "us-east-1"}
    c.update({f"conf.spark.hadoop.fs.s3a.{k}": str(v) for k, v in extra.items()})
    return c


async def _relay(latency: float) -> None:
    async def pipe(r, w, delay):
        try:
            while data := await r.read(65536):
                if delay:
                    await asyncio.sleep(delay)
                w.write(data)
                await w.drain()
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            w.close()

    async def handle(cr, cw):
        try:
            ur, uw = await asyncio.open_connection("127.0.0.1", DIRECT)
        except OSError:
            cw.close()
            return
        await asyncio.gather(pipe(cr, uw, latency), pipe(ur, cw, 0))

    server = await asyncio.start_server(handle, "127.0.0.1", SLOW)
    async with server:
        await server.serve_forever()


def up() -> None:
    subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--name", NAME, "--cpus", "1", "--memory", "2g",
                    "-p", f"127.0.0.1:{DIRECT}:8333", IMAGE, "server", "-s3", "-dir=/data",
                    "-volume.max=8"], check=True, stdout=subprocess.DEVNULL)
    for _ in range(60):
        r = subprocess.run(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}",
                            f"http://127.0.0.1:{DIRECT}/"], capture_output=True, text=True)
        if r.stdout.strip() in ("200", "403", "404"):
            break
        time.sleep(1)
    PIDFILE.parent.mkdir(parents=True, exist_ok=True)
    p = subprocess.Popen([sys.executable, "-m", "config_validation.s3", "relay"],
                         cwd=h.ROOT, start_new_session=True, stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL)
    PIDFILE.write_text(str(p.pid))


def down() -> None:
    subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    if PIDFILE.exists():
        try:
            os.kill(int(PIDFILE.read_text()), signal.SIGTERM)
        except (ProcessLookupError, ValueError):
            pass
        PIDFILE.unlink(missing_ok=True)


if __name__ == "__main__":
    op = sys.argv[1]
    if op == "relay":
        asyncio.run(_relay(LATENCY_S))
    else:
        {"up": up, "down": down}[op]()
