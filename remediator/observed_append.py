"""Client-side PySpark entry point. No remediator installation required in Spark."""


def install(path, target, request):
    import hashlib
    import json
    import threading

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


def _main():
    import os
    import sys
    from importlib.machinery import SourceFileLoader
    from pathlib import Path

    # Spark resolves only the primary resource, which is now this launcher.
    script = Path(sys.argv.pop(1)).resolve()
    sys.argv[0] = str(script)
    if sys.path and Path(sys.path[0]).resolve() == Path(__file__).resolve().parent:
        sys.path[0] = str(script.parent)
    install(
        os.environ.pop("JR_OBSERVATION_FILE"),
        os.environ.pop("JR_OBSERVATION_TARGET"),
        os.environ["JR_REQUEST"],
    )

    # Execute in the real main module. runpy restores the launcher before
    # atexit callbacks run. Keep observer dependencies local to install().
    namespace = vars(sys.modules["__main__"])
    namespace.pop("install")
    namespace.pop("_main")
    namespace["__file__"] = str(script)
    namespace["__loader__"] = SourceFileLoader("__main__", str(script))
    exec(compile(script.read_bytes(), str(script), "exec"), namespace)


if __name__ == "__main__":
    _main()
