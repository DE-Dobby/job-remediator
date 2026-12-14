"""Apply the remediator's settings to an ordinary SparkApplication manifest.

A team that already has a SparkApplication YAML (a file, a template, or a dict built in
the DAG) does not need a render function of its own: the settings a rule writes are
paths, and each path has one place in the manifest.

    conf.<key>              spec.sparkConf[<key>]                   (a string)
    env.<NAME>              spec.driver.env and spec.executor.env   (name/value, replaced)
    driver.<field>          spec.driver.<field>
    executor.<field>        spec.executor.<field>

<field> is memory, memoryOverhead, cores, coreLimit, coreRequest or instances (executor
only). cores and instances are integers in the CRD; the rest are strings. A path that
is none of these raises ValueError: an override that cannot be applied must not be
submitted as if it had been.

    apply(manifest, name, settings) -> a copy of the manifest, named `name`, settings set
    load(source)                    -> the manifest as a dict, from a dict, a path or YAML text
    renderer(source)                -> (job, name, settings) -> YAML text, for render=

Everything else in the manifest is left as it is. The attempt's labels are added by the
operator, not here.
"""
from __future__ import annotations

import copy
import pathlib
from typing import Callable

import yaml

_SIDE_FIELDS = {
    "driver": ("memory", "memoryOverhead", "cores", "coreLimit", "coreRequest"),
    "executor": ("memory", "memoryOverhead", "cores", "coreLimit", "coreRequest", "instances"),
}
_INTEGER = ("cores", "instances")


def load(source) -> dict:
    """Return a SparkApplication manifest as a dict.

    Args:
        source: a dict (copied), a pathlib.Path or a path string ending in .yaml/.yml/
            .json, or the YAML text itself.
    """
    if isinstance(source, dict):
        return copy.deepcopy(source)
    if isinstance(source, pathlib.Path) or (
            isinstance(source, str) and "\n" not in source
            and source.endswith((".yaml", ".yml", ".json"))):
        source = pathlib.Path(source).read_text()
    manifest = yaml.safe_load(source)
    if not isinstance(manifest, dict) or manifest.get("kind") != "SparkApplication":
        raise ValueError("the template is not a SparkApplication manifest")
    return manifest


def _set_env(side: dict, key: str, value) -> None:
    env = side.setdefault("env", [])
    env[:] = [e for e in env if e.get("name") != key]
    env.append({"name": key, "value": str(value)})


def apply(manifest: dict, name: str, settings: dict) -> dict:
    """Return a copy of the manifest named `name`, with every setting applied.

    Args:
        manifest: a SparkApplication manifest (load()).
        name: the attempt's SparkApplication name (metadata.name).
        settings: {target_path: value}, as core.overrides_for() returns them.

    Raises:
        ValueError: a path that has no place in a SparkApplication.
    """
    out = copy.deepcopy(manifest)
    out.setdefault("metadata", {})["name"] = name
    spec = out.setdefault("spec", {})
    for path, value in settings.items():
        if path.startswith("conf.") and len(path) > len("conf."):
            spec.setdefault("sparkConf", {})[path[len("conf."):]] = str(value)
            continue
        if path.startswith("env.") and len(path) > len("env."):
            for kind in ("driver", "executor"):
                _set_env(spec.setdefault(kind, {}), path[len("env."):], value)
            continue
        kind, _, field = path.partition(".")
        if field not in _SIDE_FIELDS.get(kind, ()):
            raise ValueError(f"{path} has no place in a SparkApplication; known paths are "
                             "conf.<key>, env.<NAME>, driver.<field>, executor.<field>")
        spec.setdefault(kind, {})[field] = int(value) if field in _INTEGER else str(value)
    return out


def renderer(source) -> Callable[[str, str, dict], str]:
    """Return a render function for RemediatedSparkJob(render=...) from a manifest.

    The source (see load()) is read once per attempt, so a file edited between two
    attempts is picked up. Jinja in a file is not rendered here: pass template= to
    RemediatedSparkJob for that.
    """
    def render(job: str, name: str, settings: dict) -> str:
        return yaml.safe_dump(apply(load(source), name, settings), sort_keys=False)
    return render
