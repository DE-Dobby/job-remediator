"""Kubernetes access: the official Python client behind a handful of calls.

Everything the package asks of a cluster goes through one Kube object (client()):

    get_app, list_apps, delete_app     SparkApplications (sparkoperator.k8s.io/v1beta2)
    list_pods, delete_pod, pod_log     pods and a pod's log
    pod_proxy                          a GET through the API server's pod proxy
    list_nodes                         the nodes

Each returns the API's own JSON as dicts, each request has a timeout
(REMEDIATOR_KUBE_TIMEOUT_S) and a failed one raises KubeError; "not found" is an
answer, not an error. What these calls need from RBAC is infra/rbac/remediator.yaml
(docs/kubernetes.md).

How the cluster is reached (REMEDIATOR_KUBE_AUTH):

    kubeconfig   a kubeconfig file: REMEDIATOR_KUBE_CONFIG, else the client's own
                 default ($KUBECONFIG, ~/.kube/config), with the context
                 REMEDIATOR_KUBE_CONTEXT, or the file's current one when that is empty
    in_cluster   the service account of the pod this runs in
    auto         (default) the kubeconfig when a file is there, otherwise in_cluster

The `kubernetes` package is the extra `job-remediator[kubernetes]`; it is imported on
the first call, so the task-log collectors work without it.

Tests put their own object behind client(): monkeypatch.setattr(kube, "client",
lambda: fake). tests/kubefake.py has one.
"""
from __future__ import annotations

import json
import os
import pathlib
import threading
import urllib.parse

from remediator import config

APPS = "/apis/sparkoperator.k8s.io/v1beta2/namespaces/{ns}/sparkapplications"
PODS = "/api/v1/namespaces/{ns}/pods"
PAGE = 500               # objects asked for per list request
# The container `kubectl logs` would pick in a Spark driver pod that has a sidecar
DRIVER_CONTAINER = "spark-kubernetes-driver"


class KubeError(RuntimeError):
    """A request to the API server failed, or the cluster could not be reached.

    Attributes:
        status: the HTTP status, or None when there was no answer (timeout, refused).
    """

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class KubeSetupError(RuntimeError):
    """No client could be built: the package is missing or there is no configuration."""


def selector(labels: dict) -> str:
    """Return a label selector that matches objects carrying every one of `labels`."""
    return ",".join(f"{k}={v}" for k, v in labels.items())


def _kubeconfig_present() -> bool:
    if config.KUBE_CONFIG:
        return True
    paths = [p for p in os.environ.get("KUBECONFIG", "").split(os.pathsep) if p] \
        or [str(pathlib.Path.home() / ".kube" / "config")]
    return any(pathlib.Path(p).expanduser().is_file() for p in paths)


def _api_client():
    """Build the client's ApiClient from the settings. See the module docstring."""
    try:
        from kubernetes import client as k8s, config as k8s_config
    except ImportError as exc:
        raise KubeSetupError(
            "the Kubernetes collector needs the 'kubernetes' package: "
            "pip install 'job-remediator[kubernetes]'") from exc
    mode = config.KUBE_AUTH
    if mode not in ("auto", "kubeconfig", "in_cluster"):
        raise KubeSetupError(f"REMEDIATOR_KUBE_AUTH='{mode}': must be auto, kubeconfig "
                             f"or in_cluster")
    if mode == "auto":
        mode = "kubeconfig" if _kubeconfig_present() else "in_cluster"
    cfg = k8s.Configuration()
    try:
        if mode == "in_cluster":
            k8s_config.load_incluster_config(client_configuration=cfg)
        else:
            k8s_config.load_kube_config(config_file=config.KUBE_CONFIG or None,
                                        context=config.KUBE_CONTEXT or None,
                                        client_configuration=cfg)
    except k8s_config.ConfigException as exc:
        raise KubeSetupError(f"no Kubernetes configuration ({mode}): {exc}") from exc
    # urllib3's default is three retries, each with the full timeout
    cfg.retries = 1
    return k8s.ApiClient(cfg)


class Kube:
    """The calls the package makes to one cluster. See the module docstring.

    Args:
        api_client: a kubernetes.client.ApiClient; built from the settings on the first
            request when left out.
        timeout_s: seconds one request may take (default REMEDIATOR_KUBE_TIMEOUT_S).
    """

    def __init__(self, api_client=None, timeout_s: float | None = None) -> None:
        self._api = api_client
        self.timeout_s = config.KUBE_TIMEOUT_S if timeout_s is None else timeout_s

    def _request(self, method: str, path: str, query: dict | None = None,
                 body: dict | None = None, text: bool = False):
        """Send one request and return the parsed JSON answer (None when it is empty),
        or the answer's text with `text`.

        Raises:
            KubeError: on any answer that is not 2xx, and when none came in time.
        """
        if self._api is None:
            self._api = _api_client()
        headers = {"Accept": "*/*" if text else "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        try:
            resp = self._api.call_api(
                path, method, query_params=[(k, v) for k, v in (query or {}).items()],
                header_params=headers, body=body, auth_settings=["BearerToken"],
                _preload_content=False, _return_http_data_only=True,
                _request_timeout=self.timeout_s)
            data = resp.data.decode("utf-8", "replace")
        except Exception as exc:
            status = getattr(exc, "status", None)
            what = (getattr(exc, "reason", None) or type(exc).__name__) if status else \
                f"{type(exc).__name__}: {exc}"
            detail = getattr(exc, "body", None)
            if isinstance(detail, bytes):
                detail = detail.decode("utf-8", "replace")
            try:
                detail = json.loads(detail or "").get("message") or detail
            except (ValueError, AttributeError):
                pass
            raise KubeError(f"{method} {path}: {status or 'no answer'} {what}"
                            + (f": {str(detail)[:300]}" if status and detail else ""),
                            status=status if isinstance(status, int) and status else None
                            ) from exc
        if text:
            return data
        try:
            return json.loads(data) if data.strip() else None
        except ValueError as exc:
            raise KubeError(f"{method} {path}: the answer is not JSON") from exc

    def _get(self, path: str) -> dict | None:
        try:
            return self._request("GET", path)
        except KubeError as exc:
            if exc.status == 404:
                return None
            raise

    def _list(self, path: str, label_selector: str | None = None) -> list[dict]:
        items, token = [], None
        while True:
            query = {"limit": PAGE}
            if label_selector:
                query["labelSelector"] = label_selector
            if token:
                query["continue"] = token
            page = self._request("GET", path, query) or {}
            items += page.get("items") or []
            token = (page.get("metadata") or {}).get("continue")
            if not token:
                return items

    def _delete(self, path: str, uid: str | None) -> bool:
        body = {"kind": "DeleteOptions", "apiVersion": "v1", "propagationPolicy": "Background"}
        if uid:
            # A name can be given to a new object; only the one that was looked at goes
            body["preconditions"] = {"uid": uid}
        try:
            self._request("DELETE", path, body=body)
        except KubeError as exc:
            if exc.status == 404:
                return False
            raise
        return True

    # ------------------------------------------------------------ SparkApplications

    def get_app(self, namespace: str, name: str) -> dict | None:
        """Return one SparkApplication, or None if there is none by that name."""
        return self._get(f"{APPS.format(ns=namespace)}/{urllib.parse.quote(name, safe='')}")

    def list_apps(self, namespace: str, label_selector: str | None = None) -> list[dict]:
        """Return the namespace's SparkApplications, all of them or those selected."""
        return self._list(APPS.format(ns=namespace), label_selector)

    def delete_app(self, namespace: str, name: str, uid: str | None = None) -> bool:
        """Delete a SparkApplication; its pods follow by garbage collection. With `uid`
        only that very object is deleted (409 otherwise).

        Returns:
            False if there was none by that name.
        """
        return self._delete(
            f"{APPS.format(ns=namespace)}/{urllib.parse.quote(name, safe='')}", uid)

    # ------------------------------------------------------------ pods and nodes

    def list_pods(self, namespace: str, label_selector: str | None = None) -> list[dict]:
        return self._list(PODS.format(ns=namespace), label_selector)

    def delete_pod(self, namespace: str, name: str, uid: str | None = None) -> bool:
        return self._delete(
            f"{PODS.format(ns=namespace)}/{urllib.parse.quote(name, safe='')}", uid)

    def pod_log(self, namespace: str, pod: str, tail: int) -> str:
        """Return the last `tail` lines of a pod's log. Of a pod with several containers
        it is the Spark driver container's."""
        path = f"{PODS.format(ns=namespace)}/{urllib.parse.quote(pod, safe='')}/log"
        try:
            return self._request("GET", path, {"tailLines": tail}, text=True)
        except KubeError as exc:
            if exc.status != 400 or "container" not in str(exc):
                raise
        return self._request("GET", path, {"tailLines": tail, "container": DRIVER_CONTAINER},
                             text=True)

    def pod_proxy(self, namespace: str, pod: str, port: int, path: str):
        """GET `path` (it may carry a query string) from a port of a pod, through the
        API server's pod proxy, and return the parsed JSON (None when the answer is
        empty). Needs `get` on pods/proxy."""
        path, _, query = path.partition("?")
        return self._request(
            "GET", f"{PODS.format(ns=namespace)}/{urllib.parse.quote(pod, safe='')}:{port}"
                   f"/proxy/{path.lstrip('/')}",
            dict(urllib.parse.parse_qsl(query, keep_blank_values=True)))

    def list_nodes(self) -> list[dict]:
        return self._list("/api/v1/nodes")


_client: Kube | None = None
_lock = threading.Lock()


def client() -> Kube:
    """Return the process's Kube, built from the settings on first use."""
    global _client
    with _lock:
        if _client is None:
            _client = Kube()
        return _client
