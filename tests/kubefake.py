"""An in-memory stand-in for remediator.kube.Kube: the same calls, answered from dicts.

    fake = FakeKube()
    fake.app("spark", "orders-1", state="FAILED", labels={...})
    fake.pod("spark", "orders-1-driver", app="orders-1")
    monkeypatch.setattr(kube, "client", lambda: fake)

Deletes are applied and recorded in `calls`; `fail` makes chosen calls raise KubeError.
"""
from __future__ import annotations

from remediator.kube import KubeError


def matches(labels: dict, selector: str | None) -> bool:
    """Evaluate the selectors the package uses: `k=v`, `!k`, joined by commas."""
    for term in filter(None, (selector or "").split(",")):
        if term.startswith("!"):
            if term[1:] in labels:
                return False
        else:
            key, _, value = term.partition("=")
            if labels.get(key) != value:
                return False
    return True


class FakeKube:
    def __init__(self) -> None:
        self.apps: dict = {}          # (namespace, name) -> SparkApplication
        self.pods: dict = {}          # (namespace, name) -> pod
        self.logs: dict = {}          # (namespace, pod) -> text
        self.proxy: dict = {}         # path -> answer, behind every pod
        self.nodes: list = []
        self.calls: list = []         # (verb, ...) of every call
        self.fail: dict = {}          # verb -> KubeError to raise
        self.keep_pods = False        # deleting an app leaves its pods (no garbage collection)
        self._n = 0

    def _call(self, verb: str, *args):
        self.calls.append((verb, *args))
        if verb in self.fail:
            raise self.fail[verb]

    def app(self, namespace: str, name: str, state: str | None = "FAILED",
            labels: dict | None = None, ended_at: str | None = None,
            created: str = "2026-11-01T00:00:00Z", **extra) -> dict:
        self._n += 1
        status = {"applicationState": {"state": state}} if state else {}
        if ended_at:
            status["terminationTime"] = ended_at
        cr = {"metadata": {"name": name, "namespace": namespace, "uid": f"uid-{self._n}",
                           "labels": labels or {}, "creationTimestamp": created},
              "spec": {}, "status": status, **extra}
        self.apps[(namespace, name)] = cr
        return cr

    def pod(self, namespace: str, name: str, app: str, phase: str = "Failed",
            role: str = "driver") -> dict:
        self._n += 1
        pod = {"metadata": {"name": name, "namespace": namespace, "uid": f"uid-{self._n}",
                            "labels": {"sparkoperator.k8s.io/app-name": app, "spark-role": role}},
               "status": {"phase": phase}}
        self.pods[(namespace, name)] = pod
        return pod

    # ------------------------------------------------------------ the Kube calls

    def get_app(self, namespace, name):
        self._call("get_app", namespace, name)
        return self.apps.get((namespace, name))

    def list_apps(self, namespace, label_selector=None):
        self._call("list_apps", namespace, label_selector)
        return [a for (ns, _), a in self.apps.items()
                if ns == namespace and matches(a["metadata"].get("labels") or {}, label_selector)]

    def delete_app(self, namespace, name, uid=None):
        self._call("delete_app", namespace, name, uid)
        cr = self.apps.get((namespace, name))
        if cr is None:
            return False
        if uid and cr["metadata"].get("uid") != uid:
            raise KubeError("409 Conflict: the UID in the precondition does not match", 409)
        del self.apps[(namespace, name)]
        if not self.keep_pods:
            for key in [k for k, p in self.pods.items() if k[0] == namespace and
                        p["metadata"]["labels"].get("sparkoperator.k8s.io/app-name") == name]:
                del self.pods[key]
        return True

    def list_pods(self, namespace, label_selector=None):
        self._call("list_pods", namespace, label_selector)
        return [p for (ns, _), p in self.pods.items()
                if ns == namespace and matches(p["metadata"].get("labels") or {}, label_selector)]

    def delete_pod(self, namespace, name, uid=None):
        self._call("delete_pod", namespace, name, uid)
        return self.pods.pop((namespace, name), None) is not None

    def pod_log(self, namespace, pod, tail):
        self._call("pod_log", namespace, pod, tail)
        return self.logs.get((namespace, pod), "")

    def pod_proxy(self, namespace, pod, port, path):
        self._call("pod_proxy", namespace, pod, port, path)
        if path not in self.proxy:
            raise KubeError("404 Not Found: the server could not find the requested resource", 404)
        return self.proxy[path]

    def list_nodes(self):
        self._call("list_nodes")
        return list(self.nodes)

    def changes(self) -> list:
        """The calls that changed something."""
        return [c for c in self.calls if c[0].startswith("delete")]
