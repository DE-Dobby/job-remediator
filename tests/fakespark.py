"""A fake `spark-submit` program for the wrapper's tests.

make(tmp_path) writes an executable that records its arguments and environment as JSON
next to itself and prints a fixed driver output; FAKE_SPARK_RC is its exit code and
FAKE_SPARK_OUT the file whose text it prints.
"""
import pathlib
import stat

BROADCAST = ("26/01/01 10:00:09 ERROR TaskSetManager: Task failed\n"
             "org.apache.spark.sql.errors.SparkOutOfMemoryError: Not enough memory to build "
             "and broadcast the table to all worker nodes. As a workaround, you can either "
             "disable broadcast by setting spark.sql.autoBroadcastJoinThreshold to -1 or "
             "increase the spark driver memory by setting spark.driver.memory to a higher "
             "value.\n")

SCRIPT = '''#!{python}
import json, os, pathlib, sys
here = pathlib.Path(__file__).resolve().parent
(here / "call.json").write_text(json.dumps({{
    "args": sys.argv[1:],
    "env": {{k: v for k, v in os.environ.items() if k.startswith("FAKE_") or k == "MY_ENV"}}}}))
out = os.environ.get("FAKE_SPARK_OUT")
sys.stdout.write(pathlib.Path(out).read_text() if out else "")
sys.exit(int(os.environ.get("FAKE_SPARK_RC", "0")))
'''


def make(directory) -> pathlib.Path:
    import sys
    path = pathlib.Path(directory) / "fake-spark-submit"
    path.write_text(SCRIPT.format(python=sys.executable))
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return path
