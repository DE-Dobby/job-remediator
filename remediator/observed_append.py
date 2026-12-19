"""Client-side PySpark entry point. No remediator installation required in Spark."""

import hashlib
import json
import os
import runpy
import sys
import threading
from pathlib import Path


def install(path, target, request):
    from pyspark.sql import Observation
    from pyspark.sql import functions as F
    from pyspark.sql.readwriter import DataFrameWriterV2

    def observe(df):
        app = df.sparkSession.sparkContext.applicationId
        plan = df._jdf.queryExecution().analyzed().toString()
        token = hashlib.sha256(json.dumps([request, app, target, plan]).encode()).hexdigest()
        metric = Observation()
        observed = df.observe(metric, F.count(F.lit(1)).alias("rows"))
        return observed, metric, {"app": app, "request": request, "target": target, "token": token}

    def record(event):
        # A start without an end, or multiple writes, cannot establish success.
        with open(path, "a", encoding="utf8") as stream:
            stream.write(json.dumps(event) + "\n")

    def completed(metric, event):
        def read():
            try:
                counts.append(metric.get["rows"])
            except Exception:  # noqa: BLE001 - missing metrics invalidate the pair
                return

        # Some optimizers can eliminate the observation. Never wait indefinitely.
        counts = []
        worker = threading.Thread(target=read, daemon=True)
        worker.start()
        worker.join(2)
        if counts:
            record(dict(event, rows=counts[0]))

    init = DataFrameWriterV2.__init__
    append = DataFrameWriterV2.append
    option = DataFrameWriterV2.option
    options = DataFrameWriterV2.options

    def prepare(writer, df, table):
        if table == target and not df.isStreaming:
            df, metric, event = observe(df)
            writer._jr_observation = (metric, event)
        init(writer, df, table)
        if hasattr(writer, "_jr_observation"):
            # Set the default before user options. A conflicting request stays visible.
            option(writer, "snapshot-property.jr-request", request)

    def capture(writer, key, value):
        if hasattr(writer, "_jr_observation") and key == "snapshot-property.jr-input":
            writer._jr_observation[1]["version"] = str(value)
        return option(writer, key, value)

    def capture_many(writer, **values):
        if hasattr(writer, "_jr_observation") and "snapshot-property.jr-input" in values:
            writer._jr_observation[1]["version"] = str(values["snapshot-property.jr-input"])
        return options(writer, **values)

    def write(writer):
        if not hasattr(writer, "_jr_observation"):
            record({"other": True})
            return append(writer)
        metric, event = writer._jr_observation
        record(event)
        option(writer, "snapshot-property.jr-observation", event["token"])
        result = append(writer)
        completed(metric, event)
        return result

    DataFrameWriterV2.__init__ = prepare
    DataFrameWriterV2.append = write
    DataFrameWriterV2.option = capture
    DataFrameWriterV2.options = capture_many


if __name__ == "__main__":
    script = sys.argv.pop(1)
    sys.argv[0] = script
    sys.path.insert(0, str(Path(script).resolve().parent))
    install(
        os.environ.pop("JR_OBSERVATION_FILE"),
        os.environ.pop("JR_OBSERVATION_TARGET"),
        os.environ["JR_REQUEST"],
    )
    runpy.run_path(script, run_name="__main__")
