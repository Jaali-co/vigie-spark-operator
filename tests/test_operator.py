"""Tests unitaires — labels et dry_run SparkK8sOperator."""

from __future__ import annotations

import sys
import time
import types
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

# Stub Airflow avant import de l'operator (pas besoin d'Airflow installé pour ces tests)
_airflow = types.ModuleType("airflow")
_models = types.ModuleType("airflow.models")


class _FakeBaseOperator:
    template_fields: tuple = ()

    def __init__(self, **kwargs):
        self.log = MagicMock()
        for key, value in kwargs.items():
            setattr(self, key, value)


_models.BaseOperator = _FakeBaseOperator


class _FakeVariable:
    @staticmethod
    def get(*_a, **_k):
        return {}


_models.Variable = _FakeVariable
sys.modules["airflow"] = _airflow
sys.modules["airflow.models"] = _models

# Stub kubernetes minimal (chargé au import operator)
_k8s = types.ModuleType("kubernetes")
_k8s_client = types.ModuleType("kubernetes.client")
_k8s_config = types.ModuleType("kubernetes.config")
_k8s_exc = types.ModuleType("kubernetes.client.exceptions")


class _ApiException(Exception):
    def __init__(self, status=500, reason="err"):
        self.status = status
        self.reason = reason


_k8s_exc.ApiException = _ApiException
_k8s_client.exceptions = _k8s_exc
_k8s_client.CustomObjectsApi = MagicMock
_k8s_client.CoreV1Api = MagicMock
_k8s_client.V1DeleteOptions = MagicMock
_k8s.client = _k8s_client
_k8s.config = _k8s_config
sys.modules["kubernetes"] = _k8s
sys.modules["kubernetes.client"] = _k8s_client
sys.modules["kubernetes.config"] = _k8s_config
sys.modules["kubernetes.client.exceptions"] = _k8s_exc

# Force re-bind BaseOperator from our AF stub (compat may have been imported earlier).
for mod in (
    "vigie_spark_operator.compat",
    "vigie_spark_operator.operator",
    "vigie_spark_operator",
):
    sys.modules.pop(mod, None)

from vigie_spark_operator import SparkK8sOperator, __version__
from vigie_spark_operator.labels import airflow_labels, sanitize_label_value
from vigie_spark_operator.retry import k8s_call_with_retry


def _ctx(dag_id="my-dag", task_id="spark_pi", run_id="manual__2026-09-05T10:00:00+00:00"):
    return {
        "dag": SimpleNamespace(dag_id=dag_id),
        "task": SimpleNamespace(task_id=task_id),
        "run_id": run_id,
        "ts_nodash": "20260905T100000",
        "ti": SimpleNamespace(try_number=1),
    }


def test_version():
    assert __version__ == "0.2.0"


def test_sanitize_truncates_and_cleans():
    long_run = "x" * 80
    assert len(sanitize_label_value(long_run)) <= 63
    assert sanitize_label_value("dag/with spaces!") == "dag-with-spaces"


def test_airflow_labels_from_context():
    labels = airflow_labels(_ctx())
    assert labels["dag_id"] == "my-dag"
    assert labels["task_id"] == "spark_pi"
    assert "managed-by" not in labels
    assert len(labels["run_id"]) <= 63


def test_airflow_labels_managed_by():
    labels = airflow_labels(_ctx(), managed_by="vigie")
    assert labels["managed-by"] == "vigie"


def test_security_defaults():
    op = SparkK8sOperator(
        task_id="spark_pi",
        name="pi",
        namespace="ns",
        image="spark:3.5.1",
        main_application_file="local:///x.py",
    )
    spec = op._build_spark_app_spec(_ctx())
    for side in ("driver", "executor"):
        assert spec["spec"][side]["securityContext"]["runAsUser"] == 185
        assert spec["spec"][side]["securityContext"]["runAsNonRoot"] is True
        assert spec["spec"][side]["podSecurityContext"]["fsGroup"] == 185
        assert spec["spec"][side]["securityContext"]["allowPrivilegeEscalation"] is False


def test_security_overrides_shared_and_per_role():
    op = SparkK8sOperator(
        task_id="spark_pi",
        name="pi",
        namespace="ns",
        image="spark:3.5.1",
        main_application_file="local:///x.py",
        run_as_user=185,
        fs_group=185,
        executor_run_as_user=1000,
    )
    spec = op._build_spark_app_spec(_ctx())
    assert spec["spec"]["driver"]["securityContext"]["runAsUser"] == 185
    assert spec["spec"]["driver"]["podSecurityContext"]["fsGroup"] == 185
    assert spec["spec"]["executor"]["securityContext"]["runAsUser"] == 1000
    assert spec["spec"]["executor"]["podSecurityContext"]["fsGroup"] == 185


def _op(**kwargs):
    return SparkK8sOperator(
        task_id="spark_pi", name="pi", namespace="ns", image="spark:3.5.1",
        main_application_file="local:///x.py", **kwargs,
    )


def test_root_only_when_asked_for():
    op = _op(run_as_user=0, fs_group=0)
    sc = op._build_spark_app_spec(_ctx())["spec"]["driver"]["securityContext"]
    assert sc["runAsUser"] == 0
    assert "runAsNonRoot" not in sc  # contradictoire : le pod ne démarrerait pas
    assert op.log.warning.called


def test_pod_user_is_not_the_airflow_run_as_user():
    """BaseOperator.run_as_user ferait lancer la tâche Airflow avec sudo -u."""
    assert getattr(_op(run_as_user=1000), "run_as_user", None) is None


def test_executor_memory_limit():
    assert "executor_memory_limit" in SparkK8sOperator.template_fields
    assert "memoryLimit" not in _op()._build_spark_app_spec(_ctx())["spec"]["executor"]
    spec = _op(executor_memory_limit="2g")._build_spark_app_spec(_ctx())
    assert spec["spec"]["executor"]["memoryLimit"] == "2g"


def test_image_pull_error_is_reported():
    """L'événement du vrai client K8s porte `involved_object` : l'erreur d'image ne
    doit pas être masquée par un AttributeError."""
    op = _op()
    event = SimpleNamespace(
        reason="Failed", message="Failed to pull image: ErrImagePull",
        involved_object=SimpleNamespace(field_path="spec.containers{spark-kubernetes-driver}"),
    )
    op._core_api = MagicMock()
    op._core_api.list_namespaced_event.return_value = SimpleNamespace(items=[event])
    with pytest.raises(Exception, match="Impossible de puller l'image 'spark:3.5.1'"):
        op._check_image_pull_error("pi-driver")


def test_build_spec_injects_labels_on_driver_and_executor():
    op = SparkK8sOperator(
        task_id="spark_pi",
        name="pi",
        namespace="airflow2-spark-jobs",
        image="spark:3.5.1",
        main_application_file="local:///opt/spark/examples/jars/x.jar",
        application_type="Scala",
        main_class="org.apache.spark.examples.SparkPi",
        executor_instances=1,
        managed_by="vigie",
    )
    spec = op._build_spark_app_spec(_ctx())
    for side in ("driver", "executor"):
        labels = spec["spec"][side]["labels"]
        assert labels["dag_id"] == "my-dag"
        assert labels["task_id"] == "spark_pi"
        assert labels["managed-by"] == "vigie"
        assert "run_id" in labels
    assert spec["metadata"]["labels"]["dag_id"] == "my-dag"


def test_build_spec_without_managed_by_omits_label():
    op = SparkK8sOperator(
        task_id="spark_pi",
        name="pi",
        namespace="ns",
        image="spark:3.5.1",
        main_application_file="local:///x.py",
    )
    labels = op._build_spark_app_spec(_ctx())["spec"]["driver"]["labels"]
    assert "managed-by" not in labels
    assert labels["dag_id"] == "my-dag"


def test_dry_run_returns_summary_without_k8s():
    op = SparkK8sOperator(
        task_id="spark_pi",
        name="pi",
        namespace="airflow2-spark-jobs",
        image="spark:3.5.1",
        main_application_file="local:///x.py",
        application_type="Python",
        dry_run=True,
        executor_instances=2,
        driver_memory="1g",
        executor_memory="2g",
    )
    # dry_run ne doit pas appeler _load_kube
    op._load_kube = MagicMock(side_effect=AssertionError("k8s should not load"))
    summary = op.execute(_ctx())
    assert summary["driver"]["memory"] == "1g"
    assert summary["executor"]["instances"] == 2
    assert summary["labels"]["driver"]["dag_id"] == "my-dag"
    op._load_kube.assert_not_called()


def test_k8s_retry_on_429():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise _ApiException(status=429, reason="too many")
        return "ok"

    assert k8s_call_with_retry(flaky, max_retries=3, base_delay=0.01) == "ok"
    assert calls["n"] == 3


def test_k8s_retry_gives_up_on_403():
    def forbidden():
        raise _ApiException(status=403, reason="nope")

    with pytest.raises(_ApiException) as ei:
        k8s_call_with_retry(forbidden, max_retries=3, base_delay=0.01)
    assert ei.value.status == 403


def test_create_spark_app_uses_api_error_retries(monkeypatch):
    """`api_error_retries` doit piloter le nombre de tentatives de l'appel de
    création initiale du SparkApplication (k8s_call_with_retry dans
    _create_spark_app), pas seulement la boucle de polling de statut."""
    import vigie_spark_operator.retry as retry_mod

    monkeypatch.setattr(retry_mod.time, "sleep", lambda *_a, **_k: None)

    op = SparkK8sOperator(
        task_id="spark_pi",
        name="pi",
        namespace="ns",
        image="spark:3.5.1",
        main_application_file="local:///x.py",
        api_error_retries=7,
    )
    op._custom_api = MagicMock()

    calls = {"n": 0}

    def flaky(*_a, **_k):
        calls["n"] += 1
        if calls["n"] < 7:
            raise _ApiException(status=429, reason="too many")
        return {}

    op._custom_api.create_namespaced_custom_object.side_effect = flaky

    op._create_spark_app({"metadata": {"name": "pi"}})

    assert calls["n"] == 7


def test_create_spark_app_gives_up_after_api_error_retries(monkeypatch):
    import vigie_spark_operator.retry as retry_mod

    monkeypatch.setattr(retry_mod.time, "sleep", lambda *_a, **_k: None)

    op = SparkK8sOperator(
        task_id="spark_pi",
        name="pi",
        namespace="ns",
        image="spark:3.5.1",
        main_application_file="local:///x.py",
        api_error_retries=2,
    )
    op._custom_api = MagicMock()
    # 503 (pas 403/409/429/507) pour vérifier l'ApiException brute remontée
    # par _create_spark_app une fois les tentatives épuisées (branche `else: raise`).
    op._custom_api.create_namespaced_custom_object.side_effect = _ApiException(status=503, reason="unavailable")

    with pytest.raises(_ApiException) as ei:
        op._create_spark_app({"metadata": {"name": "pi"}})
    assert ei.value.status == 503
    assert op._custom_api.create_namespaced_custom_object.call_count == 2


def _running_driver_pod(name="pi-driver"):
    return SimpleNamespace(
        metadata=SimpleNamespace(name=name, creation_timestamp=0),
        status=SimpleNamespace(
            phase="Running",
            container_statuses=[
                SimpleNamespace(
                    name="spark-kubernetes-driver",
                    state=SimpleNamespace(running=True, waiting=None, terminated=None),
                )
            ],
        ),
    )


def _fake_log_response(sleep_s=0.005):
    def stream():
        # Simule un driver qui continue de logguer indéfiniment : sans la
        # vérification de deadline, cette boucle ne se termine jamais.
        while True:
            time.sleep(sleep_s)
            yield b"driver still running\n"

    return SimpleNamespace(stream=stream)


def test_run_job_stops_streaming_logs_once_timeout_job_elapses():
    """Régression : un driver qui logue en continu au-delà de timeout_job ne
    doit pas bloquer indéfiniment dans la lecture des logs — sans la
    vérification de deadline dans la boucle `for line in logs.stream()`
    (operator.py::_run_job), ce test ne terminerait jamais puisque le
    générateur de logs ne s'arrête jamais de lui-même."""
    op = SparkK8sOperator(
        task_id="spark_pi",
        name="pi",
        namespace="ns",
        image="spark:3.5.1",
        main_application_file="local:///x.py",
        timeout_pod_discovery=5,
        timeout_pod_running=5,
        timeout_job=0.05,
        poll_interval=0.01,
    )
    driver_pod = _running_driver_pod()
    core_api = MagicMock()
    core_api.list_namespaced_pod.return_value = SimpleNamespace(items=[driver_pod])
    core_api.read_namespaced_pod.return_value = driver_pod
    core_api.read_namespaced_pod_log.return_value = _fake_log_response()
    op._core_api = core_api

    # Une fois sorti de la lecture des logs, le job est déjà "terminé" du
    # point de vue de l'API — seul point sous test : y arrive-t-on ?
    custom_api = MagicMock()
    custom_api.get_namespaced_custom_object.return_value = {
        "status": {"applicationState": {"state": "COMPLETED"}}
    }
    op._custom_api = custom_api

    start = time.time()
    result = op._run_job()
    elapsed = time.time() - start

    assert result == "COMPLETED"
    assert elapsed < 2.0, (
        f"_run_job() a pris {elapsed:.2f}s — la boucle de streaming des logs "
        "semble ne jamais s'être arrêtée malgré le dépassement de timeout_job"
    )
    custom_api.get_namespaced_custom_object.assert_called()
