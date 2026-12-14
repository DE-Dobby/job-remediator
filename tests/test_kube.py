"""remediator/kube.py: what is sent to the API server and what comes of its answers.

The client's ApiClient is replaced by one that answers from a script, so the `kubernetes`
package is not needed here. Against a real API server the same calls were run on k3d
(docs/kubernetes.md).
"""
import json
import types

import pytest

from remediator import config, kube

APPS = "/apis/sparkoperator.k8s.io/v1beta2/namespaces/spark/sparkapplications"


class ApiError(Exception):
    """Shaped like kubernetes.client.exceptions.ApiException."""

    def __init__(self, status, reason, body=""):
        self.status, self.reason, self.body = status, reason, body


class Api:
    """Answers call_api() with the next of `answers`: an object (sent as JSON), text, or
    an exception to raise."""

    def __init__(self, *answers):
        self.answers, self.sent = list(answers), []

    def call_api(self, path, method, **kw):
        self.sent.append((method, path, dict(kw["query_params"]), kw.get("body"), kw))
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        data = answer if isinstance(answer, str) else json.dumps(answer)
        return types.SimpleNamespace(data=data.encode())


def test_every_request_has_the_timeout_and_asks_for_no_typed_answer():
    api = Api({"metadata": {"name": "a"}})
    assert kube.Kube(api, timeout_s=7).get_app("spark", "a") == {"metadata": {"name": "a"}}
    method, path, query, body, kw = api.sent[0]
    assert (method, path, query, body) == ("GET", f"{APPS}/a", {}, None)
    assert kw["_request_timeout"] == 7 and kw["_preload_content"] is False
    assert kw["auth_settings"] == ["BearerToken"]
    assert kube.Kube(Api()).timeout_s == config.KUBE_TIMEOUT_S


def test_not_found_is_an_answer_and_anything_else_an_error():
    k = kube.Kube(Api(ApiError(404, "Not Found"), ApiError(404, "Not Found"),
                      ApiError(403, "Forbidden", '{"message": "sparkapplications is forbidden"}'),
                      TimeoutError("read timed out")))
    assert k.get_app("spark", "a") is None
    assert k.delete_app("spark", "a") is False
    with pytest.raises(kube.KubeError, match="403 Forbidden: sparkapplications is forbidden") as e:
        k.get_app("spark", "a")
    assert e.value.status == 403
    with pytest.raises(kube.KubeError, match="no answer TimeoutError: read timed out") as e:
        k.list_apps("spark")
    assert e.value.status is None


def test_a_list_is_read_page_by_page_with_its_selector():
    api = Api({"items": [{"n": 1}], "metadata": {"continue": "next"}},
              {"items": [{"n": 2}], "metadata": {}})
    assert kube.Kube(api).list_apps("spark", "remediator/run=ab,remediator/attempt=2") == [
        {"n": 1}, {"n": 2}]
    assert [s[2] for s in api.sent] == [
        {"limit": kube.PAGE, "labelSelector": "remediator/run=ab,remediator/attempt=2"},
        {"limit": kube.PAGE, "labelSelector": "remediator/run=ab,remediator/attempt=2",
         "continue": "next"}]
    api = Api({"items": []})
    assert kube.Kube(api).list_pods("other") == [] and api.sent[0][1:3] == (
        "/api/v1/namespaces/other/pods", {"limit": kube.PAGE})
    api = Api({"items": [{"metadata": {"name": "n"}}]})
    assert len(kube.Kube(api).list_nodes()) == 1 and api.sent[0][1] == "/api/v1/nodes"


def test_a_delete_names_the_object_it_means():
    api = Api({"status": "Success"}, {"status": "Success"})
    k = kube.Kube(api)
    assert k.delete_app("spark", "a", uid="u-1") is True
    assert k.delete_pod("spark", "a-driver") is True
    assert api.sent[0][:2] == ("DELETE", f"{APPS}/a")
    assert api.sent[0][3] == {"kind": "DeleteOptions", "apiVersion": "v1",
                              "propagationPolicy": "Background", "preconditions": {"uid": "u-1"}}
    assert api.sent[1][1] == "/api/v1/namespaces/spark/pods/a-driver"
    assert "preconditions" not in api.sent[1][3]


def test_a_pod_log_is_text_and_a_sidecar_does_not_hide_the_driver():
    api = Api("line 1\nline 2\n")
    assert kube.Kube(api).pod_log("spark", "a-driver", 4000) == "line 1\nline 2\n"
    assert api.sent[0][1:3] == ("/api/v1/namespaces/spark/pods/a-driver/log", {"tailLines": 4000})
    api = Api(ApiError(400, "Bad Request", '{"message": "a container name must be specified"}'),
              "driver log")
    assert kube.Kube(api).pod_log("spark", "a-driver", 10) == "driver log"
    assert api.sent[1][2] == {"tailLines": 10, "container": kube.DRIVER_CONTAINER}
    with pytest.raises(kube.KubeError):
        kube.Kube(Api(ApiError(400, "Bad Request", "pod is waiting to start"))).pod_log(
            "spark", "a-driver", 10)


def test_the_pod_proxy_keeps_the_query_and_an_empty_list_is_not_no_answer():
    api = Api([], "")
    k = kube.Kube(api)
    assert k.pod_proxy("spark", "a-driver", 4040, "api/v1/applications/x/stages/1/0?details=true") == []
    assert api.sent[0][1:3] == (
        "/api/v1/namespaces/spark/pods/a-driver:4040/proxy/api/v1/applications/x/stages/1/0",
        {"details": "true"})
    assert k.pod_proxy("spark", "a-driver", 4040, "api/v1/x") is None


def test_selector():
    assert kube.selector({"a": "1", "b/c": "2"}) == "a=1,b/c=2"


# ---------------------------------------------------------------- how the cluster is reached

@pytest.fixture
def loaders(monkeypatch):
    """Record which of the client's two loaders is called, and with what."""
    k8s_config = pytest.importorskip("kubernetes.config")
    called = []
    monkeypatch.setattr(k8s_config, "load_kube_config",
                        lambda config_file, context, client_configuration:
                        called.append(("kubeconfig", config_file, context)))
    monkeypatch.setattr(k8s_config, "load_incluster_config",
                        lambda client_configuration: called.append(("in_cluster",)))
    return called


def test_auto_takes_the_kubeconfig_when_there_is_one(loaders, monkeypatch, tmp_path):
    monkeypatch.setattr(config, "KUBE_AUTH", "auto")
    monkeypatch.setattr(config, "KUBE_CONFIG", "")
    monkeypatch.setattr(config, "KUBE_CONTEXT", "prod-a")
    (tmp_path / "config").write_text("apiVersion: v1\n")
    monkeypatch.setenv("KUBECONFIG", str(tmp_path / "config"))
    kube._api_client()
    monkeypatch.setenv("KUBECONFIG", str(tmp_path / "none"))     # a pod: no file
    api = kube._api_client()
    assert loaders == [("kubeconfig", None, "prod-a"), ("in_cluster",)]
    assert api.configuration.retries == 1


def test_the_file_and_the_context_can_be_named_and_in_cluster_forced(loaders, monkeypatch):
    monkeypatch.setattr(config, "KUBE_AUTH", "auto")
    monkeypatch.setattr(config, "KUBE_CONFIG", "/etc/remediator/kubeconfig")
    monkeypatch.setattr(config, "KUBE_CONTEXT", "")
    kube._api_client()
    monkeypatch.setattr(config, "KUBE_AUTH", "in_cluster")
    kube._api_client()
    assert loaders == [("kubeconfig", "/etc/remediator/kubeconfig", None), ("in_cluster",)]
    monkeypatch.setattr(config, "KUBE_AUTH", "incluster")
    with pytest.raises(kube.KubeSetupError, match="auto, kubeconfig or in_cluster"):
        kube._api_client()


def test_a_missing_configuration_is_said_so(monkeypatch, tmp_path):
    pytest.importorskip("kubernetes")
    monkeypatch.setattr(config, "KUBE_AUTH", "kubeconfig")
    monkeypatch.setattr(config, "KUBE_CONFIG", str(tmp_path / "none"))
    with pytest.raises(kube.KubeSetupError, match="no Kubernetes configuration"):
        kube.Kube().list_nodes()


def test_without_the_package_the_error_names_the_extra(monkeypatch):
    import sys
    monkeypatch.setitem(sys.modules, "kubernetes", None)
    with pytest.raises(kube.KubeSetupError, match=r"job-remediator\[kubernetes\]"):
        kube.Kube().list_nodes()
