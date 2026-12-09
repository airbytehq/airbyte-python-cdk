from types import SimpleNamespace

from airbyte_cdk.manifest_server.helpers import metrics as manifest_metrics


def test_deployment_tags_fall_back_to_deployment_environment(monkeypatch):
    monkeypatch.delenv("DD_ENV", raising=False)
    monkeypatch.setenv("DEPLOYMENT_ENV", "prod")
    monkeypatch.setenv("DD_SERVICE", "airbyte-manifest-server")

    assert manifest_metrics._constant_tags() == [
        "env:prod",
        "service:airbyte-manifest-server",
    ]


def test_deployment_tags_prefer_datadog_environment(monkeypatch):
    monkeypatch.setenv("DD_ENV", "canary")
    monkeypatch.setenv("DEPLOYMENT_ENV", "prod")
    monkeypatch.setenv("DD_SERVICE", "airbyte-manifest-server")

    assert manifest_metrics._constant_tags() == [
        "env:canary",
        "service:airbyte-manifest-server",
    ]


def test_deployment_tags_omit_environment_when_neither_variable_exists(monkeypatch):
    monkeypatch.delenv("DD_ENV", raising=False)
    monkeypatch.delenv("DEPLOYMENT_ENV", raising=False)
    monkeypatch.setenv("DD_SERVICE", "airbyte-manifest-server")

    assert manifest_metrics._constant_tags() == ["service:airbyte-manifest-server"]


def test_metric_is_a_noop_without_a_configured_agent(monkeypatch):
    def fail_import(_module):
        raise AssertionError("Datadog should not be imported")

    monkeypatch.delenv("DD_AGENT_HOST", raising=False)
    monkeypatch.setattr(manifest_metrics.importlib, "import_module", fail_import)
    manifest_metrics._get_client.cache_clear()

    try:
        manifest_metrics.record_operation_timeout("test_read")
    finally:
        manifest_metrics._get_client.cache_clear()


def test_client_uses_explicit_deployment_tags(monkeypatch):
    captured = {}
    statsd_client = object()

    def dogstatsd(**kwargs):
        captured.update(kwargs)
        return statsd_client

    monkeypatch.setenv("DD_AGENT_HOST", "127.0.0.1")
    monkeypatch.setenv("DD_DOGSTATSD_PORT", "18125")
    monkeypatch.setenv("DD_ENV", "prod")
    monkeypatch.setenv("DD_SERVICE", "airbyte-manifest-server")
    monkeypatch.setattr(
        manifest_metrics.importlib,
        "import_module",
        lambda _module: SimpleNamespace(DogStatsd=dogstatsd),
    )
    manifest_metrics._get_client.cache_clear()

    try:
        assert manifest_metrics._get_client() is statsd_client
    finally:
        manifest_metrics._get_client.cache_clear()

    assert captured == {
        "host": "127.0.0.1",
        "port": 18125,
        "constant_tags": ["env:prod", "service:airbyte-manifest-server"],
        "disable_telemetry": True,
    }
