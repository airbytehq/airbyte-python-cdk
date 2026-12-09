# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Unit tests for FAST Airbyte Standard Tests."""

import copy
import functools
import logging
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import requests_mock

from airbyte_cdk.logger import init_logger
from airbyte_cdk.models import (
    AirbyteStream,
    ConfiguredAirbyteCatalog,
    ConfiguredAirbyteStream,
    DestinationSyncMode,
    SyncMode,
)
from airbyte_cdk.sources.declarative.concurrent_declarative_source import (
    ConcurrentDeclarativeSource,
)
from airbyte_cdk.sources.declarative.parsers.custom_code_compiler import validate_python_code
from airbyte_cdk.sources.source import Source
from airbyte_cdk.test.models.scenario import ConnectorTestScenario
from airbyte_cdk.test.standard_tests._job_runner import IConnector, run_test_job
from airbyte_cdk.test.standard_tests.connector_base import ConnectorTestSuiteBase
from airbyte_cdk.test.standard_tests.declarative_sources import md5_checksum
from airbyte_cdk.test.standard_tests.docker_base import DockerConnectorTestSuite
from airbyte_cdk.test.standard_tests.pytest_hooks import _scenario_test_ids


@pytest.mark.parametrize(
    "input, expected",
    [
        (ConcurrentDeclarativeSource, True),
        (Source, True),
        (None, False),
        ("", False),
        ([], False),
        ({}, False),
        (object(), False),
    ],
)
def test_is_iconnector_check(input: Any, expected: bool) -> None:
    """Assert whether inputs are valid as an IConnector object or class."""
    if isinstance(input, type):
        assert issubclass(input, IConnector) == expected
        return

    assert isinstance(input, IConnector) == expected


@pytest.mark.parametrize(
    "scenarios, expected_statuses",
    [
        pytest.param(
            [
                ConnectorTestScenario(config_path=Path("integration_tests/config.json")),
                ConnectorTestScenario(
                    config_path=Path("integration_tests/config.json"), status="succeed"
                ),
            ],
            ["succeed"],
            id="statusless_spec_entry_inherits_connection_status",
        ),
        pytest.param(
            [
                ConnectorTestScenario(
                    config_path=Path("integration_tests/config.json"), status="failed"
                ),
                ConnectorTestScenario(config_path=Path("integration_tests/config.json")),
            ],
            ["failed"],
            id="declared_status_survives_statusless_duplicate",
        ),
        pytest.param(
            [
                ConnectorTestScenario(config_path=Path("integration_tests/config.json")),
                ConnectorTestScenario(config_path=Path("secrets/config.json"), status="succeed"),
            ],
            [None, "succeed"],
            id="different_configs_not_merged",
        ),
    ],
)
def test_dedup_scenarios_merges_status(
    scenarios: list[ConnectorTestScenario],
    expected_statuses: list[str | None],
) -> None:
    deduped = DockerConnectorTestSuite._dedup_scenarios(scenarios)
    assert [scenario.status for scenario in deduped] == expected_statuses


def test_dedup_scenarios_conflicting_statuses_raise() -> None:
    scenarios = [
        ConnectorTestScenario(config_path=Path("integration_tests/config.json"), status="succeed"),
        ConnectorTestScenario(config_path=Path("integration_tests/config.json"), status="failed"),
    ]
    with pytest.raises(ValueError, match="Conflicting expected statuses"):
        DockerConnectorTestSuite._dedup_scenarios(scenarios)


@pytest.mark.parametrize(
    "config_paths, expected_ids",
    [
        pytest.param(
            [Path("integration_tests/config.json"), Path("secrets/config.json")],
            [
                "integration_tests/'config' Test Scenario",
                "secrets/'config' Test Scenario",
            ],
            id="colliding_stems_qualified_with_parent_dir",
        ),
        pytest.param(
            [Path("secrets/config.json"), Path("secrets/valid_config.json")],
            ["'config' Test Scenario", "'valid_config' Test Scenario"],
            id="unique_stems_unchanged",
        ),
    ],
)
def test_scenario_test_ids(config_paths: list[Path], expected_ids: list[str]) -> None:
    scenarios = [ConnectorTestScenario(config_path=path) for path in config_paths]
    assert _scenario_test_ids(scenarios) == expected_ids


def test_md5_checksum_matches_injected_text_with_crlf(tmp_path: Path) -> None:
    """Assert the checksum covers `read_text()`, which `create_connector` injects, not raw bytes."""
    components_py_path = tmp_path / "components.py"
    components_py_path.write_bytes(b"def sample_function():\r\n    return 1\r\n")

    validate_python_code(
        code_text=components_py_path.read_text(),
        checksums={"md5": md5_checksum(components_py_path)},
    )


class _NoArgSource:
    def __init__(self) -> None:
        self.created_with: dict[str, Any] = {}


class _CatalogConfigStateSource:
    def __init__(self, catalog: Any, config: Any, state: Any, **kwargs: Any) -> None:
        self.created_with = {"catalog": catalog, "config": config, "state": state, **kwargs}


class _OptionalArgsSource:
    def __init__(self, catalog: Any = None, config: Any = None, state: Any = None) -> None:
        self.created_with = {"catalog": catalog, "config": config, "state": state}


class _StreamReaderSource:
    def __init__(self, stream_reader: Any, spec_class: Any, catalog: Any, config: Any, state: Any):
        self.created_with = {}


def _suite_for(connector: Any, root: Path) -> type[ConnectorTestSuiteBase]:
    return type(
        "Suite",
        (ConnectorTestSuiteBase,),
        {
            "connector": connector,
            "get_connector_root_dir": classmethod(lambda cls: root),
        },
    )


@pytest.mark.parametrize(
    "connector, scenario_config, expected",
    [
        pytest.param(_NoArgSource, {"api_key": "x"}, {}, id="no_args"),
        pytest.param(
            _CatalogConfigStateSource,
            {"api_key": "x"},
            {"catalog": None, "config": {"api_key": "x"}, "state": None},
            id="required_catalog_config_state_get_scenario_config",
        ),
        pytest.param(
            _OptionalArgsSource,
            {"api_key": "x"},
            {"catalog": None, "config": {"api_key": "x"}, "state": None},
            id="optional_config_gets_scenario_config_catalog_and_state_keep_defaults",
        ),
    ],
)
def test_create_connector_supplies_required_source_args(
    tmp_path: Path,
    connector: Any,
    scenario_config: dict[str, Any],
    expected: dict[str, Any],
) -> None:
    suite = _suite_for(connector, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict=scenario_config))
    assert created.created_with == expected  # type: ignore[attr-defined]


def test_create_connector_without_scenario_passes_empty_config(tmp_path: Path) -> None:
    suite = _suite_for(_CatalogConfigStateSource, tmp_path)
    created = suite.create_connector(None)
    assert created.created_with == {"catalog": None, "config": {}, "state": None}  # type: ignore[attr-defined]


def test_create_connector_with_missing_config_file_passes_empty_config(tmp_path: Path) -> None:
    suite = _suite_for(_CatalogConfigStateSource, tmp_path)
    scenario = ConnectorTestScenario(config_path=Path("secrets/config.json"))
    created = suite.create_connector(scenario)
    assert created.created_with["config"] == {}  # type: ignore[attr-defined]


def test_create_connector_reads_config_file_relative_to_connector_root(tmp_path: Path) -> None:
    (tmp_path / "secrets").mkdir()
    (tmp_path / "secrets" / "config.json").write_text('{"start_date": "2024-01-01"}')
    suite = _suite_for(_CatalogConfigStateSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_path=Path("secrets/config.json")))
    assert created.created_with["config"] == {"start_date": "2024-01-01"}  # type: ignore[attr-defined]


def test_create_connector_names_arguments_it_cannot_supply(tmp_path: Path) -> None:
    suite = _suite_for(_StreamReaderSource, tmp_path)
    with pytest.raises(TypeError) as error:
        suite.create_connector(ConnectorTestScenario(config_dict={}))
    message = str(error.value)
    assert "`_StreamReaderSource`" in message
    assert "`stream_reader`, `spec_class`" in message
    assert "can only supply `catalog`, `config`, `state`" in message
    assert "override `create_connector()`" in message


class _CatalogAtInitSource:
    """Like a file-based source: `read` only knows the streams of the catalog it was built with."""

    def __init__(self, catalog: Any, config: Any, state: Any) -> None:
        self.created_with = {"catalog": catalog, "config": config, "state": state}

    def read(self, logger: Any, config: Any, catalog: Any, state: Any = None) -> Any:
        yield {"built_with": self.created_with, "read_with": (config, catalog, state)}


def test_create_connector_reads_with_a_source_built_for_the_read_command(tmp_path: Path) -> None:
    suite = _suite_for(_CatalogAtInitSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={"api_key": "x"}))
    assert created.created_with == {"catalog": None, "config": {"api_key": "x"}, "state": None}  # type: ignore[attr-defined]

    messages = list(created.read(None, {"api_key": "y"}, "the catalog", ["the state"]))  # type: ignore[attr-defined]

    assert messages == [
        {
            "built_with": {
                "catalog": "the catalog",
                "config": {"api_key": "y"},
                "state": ["the state"],
            },
            "read_with": ({"api_key": "y"}, "the catalog", ["the state"]),
        }
    ]


class _OptionalConfigSource:
    """Like a declarative Python source: `config` is optional and evaluated when it is built."""

    def __init__(self, catalog: Any = None, config: Any = None, state: Any = None) -> None:
        self.created_with = {"catalog": catalog, "config": config, "state": state}

    def read(self, logger: Any, config: Any, catalog: Any, state: Any = None) -> Any:
        yield {"built_with": self.created_with}


def test_create_connector_reads_sources_with_optional_arguments_with_the_command_arguments(
    tmp_path: Path,
) -> None:
    suite = _suite_for(_OptionalConfigSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={"page_id": "1"}))
    # `check` and `discover` use this source, so it is built with the scenario's config.
    assert created.created_with == {"catalog": None, "config": {"page_id": "1"}, "state": None}  # type: ignore[attr-defined]

    messages = list(created.read(None, {"page_id": "1"}, "the catalog", None))  # type: ignore[attr-defined]

    assert messages == [
        {"built_with": {"catalog": "the catalog", "config": {"page_id": "1"}, "state": None}}
    ]


def test_create_connector_leaves_an_optional_config_out_when_the_scenario_has_none(
    tmp_path: Path,
) -> None:
    suite = _suite_for(_OptionalConfigSource, tmp_path)
    created = suite.create_connector(None)
    assert created.created_with == {"catalog": None, "config": None, "state": None}  # type: ignore[attr-defined]


def test_create_connector_keeps_read_of_sources_built_without_arguments(tmp_path: Path) -> None:
    class _NoArgReadSource:
        def read(self, logger: Any, config: Any, catalog: Any, state: Any = None) -> Any:
            yield "own read"

    suite = _suite_for(_NoArgReadSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={}))
    assert "read" not in vars(created)
    assert list(created.read(None, {}, None)) == ["own read"]  # type: ignore[attr-defined]


def test_create_connector_names_a_positional_only_argument_it_cannot_supply(
    tmp_path: Path,
) -> None:
    class _PositionalOnlyConfigSource:
        def __init__(self, config: Any, /) -> None:
            pass

    suite = _suite_for(_PositionalOnlyConfigSource, tmp_path)
    with pytest.raises(TypeError, match="it requires the argument\\(s\\) `config`"):
        suite.create_connector(ConnectorTestScenario(config_dict={}))


def test_create_connector_error_does_not_show_the_values_bound_to_a_partial(
    tmp_path: Path,
) -> None:
    factory = functools.partial(_StreamReaderSource, config={"api_key": "the-secret"})
    suite = _suite_for(factory, tmp_path)
    with pytest.raises(TypeError) as error:
        suite.create_connector(ConnectorTestScenario(config_dict={}))
    message = str(error.value)
    assert "cannot instantiate `partial`" in message
    assert "the-secret" not in message


@pytest.mark.parametrize(
    "factory",
    [
        pytest.param(lambda *args, **kwargs: _CatalogAtInitSource(None, {}, None), id="var_args"),
        pytest.param(
            type(
                "_NoSignatureFactory",
                (),
                {
                    "__signature__": "not a signature",
                    "__call__": lambda self: _CatalogAtInitSource(None, {}, None),
                },
            )(),
            id="no_signature",
        ),
    ],
)
def test_create_connector_calls_a_factory_it_cannot_inspect_without_arguments(
    tmp_path: Path, factory: Any
) -> None:
    suite = _suite_for(factory, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={"api_key": "x"}))
    assert created.created_with == {"catalog": None, "config": {}, "state": None}  # type: ignore[attr-defined]
    assert "read" not in vars(created)


@pytest.mark.skipif(
    sys.version_info < (3, 14),
    reason="Before Python 3.14, a class with such an annotation cannot be defined.",
)
def test_create_connector_does_not_evaluate_the_annotations_of_the_constructor(
    tmp_path: Path,
) -> None:
    class _TypeCheckingOnlyAnnotationSource:
        def __init__(self, config: OnlyImportedForTypeChecking) -> None:  # type: ignore[name-defined]  # noqa: F821
            self.created_with = {"config": config}

    suite = _suite_for(_TypeCheckingOnlyAnnotationSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={"api_key": "x"}))
    assert created.created_with == {"config": {"api_key": "x"}}  # type: ignore[attr-defined]


def test_create_connector_resolves_the_connector_root_only_to_read_a_config() -> None:
    def _no_connector_root(cls: Any) -> Path:
        raise FileNotFoundError("no connector root")

    def _suite(connector: Any) -> type[ConnectorTestSuiteBase]:
        return type(
            "Suite",
            (ConnectorTestSuiteBase,),
            {"connector": connector, "get_connector_root_dir": classmethod(_no_connector_root)},
        )

    scenario = ConnectorTestScenario(config_dict={"api_key": "x"})
    assert _suite(_NoArgSource).create_connector(scenario).created_with == {}  # type: ignore[attr-defined]
    assert _suite(_CatalogConfigStateSource).create_connector(None).created_with == {  # type: ignore[attr-defined]
        "catalog": None,
        "config": {},
        "state": None,
    }


def test_create_connector_builds_the_read_source_only_with_the_arguments_it_supplies(
    tmp_path: Path,
) -> None:
    class _PageSizeSource:
        def __init__(self, config: Any, page_size: int = 10) -> None:
            self.created_with = {"config": config, "page_size": page_size}

        def read(self, logger: Any, config: Any, catalog: Any, state: Any = None) -> Any:
            yield self.created_with

    suite = _suite_for(_PageSizeSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={"api_key": "x"}))
    assert list(created.read(None, {"api_key": "y"}, "the catalog")) == [  # type: ignore[attr-defined]
        {"config": {"api_key": "y"}, "page_size": 10}
    ]


def test_create_connector_gives_no_read_to_a_source_without_one(tmp_path: Path) -> None:
    suite = _suite_for(_CatalogConfigStateSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={}))
    assert not hasattr(created, "read")


def test_create_connector_keeps_the_read_of_a_source_whose_attributes_cannot_be_set(
    tmp_path: Path,
) -> None:
    @dataclass(frozen=True)
    class _FrozenSource:
        catalog: Any
        config: Any
        state: Any

        def configure(self, config: Any, temp_dir: str) -> Any:
            return config

        def read(self, logger: Any, config: Any, catalog: Any, state: Any = None) -> Any:
            yield "own read"

    suite = _suite_for(_FrozenSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={"api_key": "x"}))
    assert created == _FrozenSource(None, {"api_key": "x"}, None)
    assert vars(created) == {"catalog": None, "config": {"api_key": "x"}, "state": None}
    assert list(created.read(None, {}, "the catalog")) == ["own read"]  # type: ignore[attr-defined]


class _TransformsConfigSource:
    """Like a declarative source: `configure` returns its own config, after a transformation."""

    def __init__(self, catalog: Any, config: Any, state: Any) -> None:
        self.created_with = {"catalog": catalog, "config": config, "state": state}
        self.config = {**config, "tenant": config["tenant"] + ".example"} if config else None

    def configure(self, config: Any, temp_dir: str) -> Any:
        return self.config or config

    def read(self, logger: Any, config: Any, catalog: Any, state: Any = None) -> Any:
        yield {"built_with": self.created_with["config"], "read_with": config}


def test_read_builds_the_source_from_the_raw_config_of_the_command(tmp_path: Path) -> None:
    suite = _suite_for(_TransformsConfigSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={"tenant": "acme"}))

    configured = created.configure({"tenant": "acme"}, str(tmp_path))  # type: ignore[attr-defined]
    assert configured == {"tenant": "acme.example"}

    assert list(created.read(None, configured, "the catalog")) == [  # type: ignore[attr-defined]
        {"built_with": {"tenant": "acme"}, "read_with": {"tenant": "acme.example"}}
    ]
    # A config that `configure` did not return is the config of the read.
    assert list(created.read(None, {"tenant": "other"}, "the catalog")) == [  # type: ignore[attr-defined]
        {"built_with": {"tenant": "other"}, "read_with": {"tenant": "other"}}
    ]


_TENANT_MANIFEST: dict[str, Any] = {
    "version": "6.0.0",
    "type": "DeclarativeSource",
    "check": {"type": "CheckStream", "stream_names": ["items"]},
    "spec": {
        "type": "Spec",
        "connection_specification": {
            "type": "object",
            "properties": {"tenant": {"type": "string"}},
        },
        "config_normalization_rules": {
            "type": "ConfigNormalizationRules",
            "transformations": [
                {
                    "type": "ConfigAddFields",
                    "fields": [
                        {
                            "type": "AddedFieldDefinition",
                            "path": ["tenant"],
                            "value": "{{ config['tenant'] }}.example",
                        }
                    ],
                }
            ],
        },
    },
    "streams": [
        {
            "type": "DeclarativeStream",
            "name": "items",
            "primary_key": ["id"],
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {
                    "type": "HttpRequester",
                    "url_base": "https://api.example.invalid",
                    "path": "/items",
                    "http_method": "GET",
                    "request_parameters": {"tenant": "{{ config['tenant'] }}"},
                },
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "DpathExtractor", "field_path": []},
                },
            },
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {"type": "object", "properties": {"id": {"type": "integer"}}},
            },
        }
    ],
}


class _TenantDeclarativeSource(ConcurrentDeclarativeSource):
    """A Python declarative source, built by its `run.py` with a catalog, config and state."""

    def __init__(self, catalog: Any, config: Any, state: Any) -> None:
        super().__init__(
            catalog=catalog,
            config=config,
            state=state,
            source_config=copy.deepcopy(_TENANT_MANIFEST),
        )


def test_read_transforms_the_config_of_a_declarative_source_once(tmp_path: Path) -> None:
    """The entrypoint gives `read` the first source's config, which is already transformed."""
    suite = _suite_for(_TenantDeclarativeSource, tmp_path)
    scenario = ConnectorTestScenario(config_dict={"tenant": "acme"})
    catalog = ConfiguredAirbyteCatalog(
        streams=[
            ConfiguredAirbyteStream(
                stream=AirbyteStream(
                    name="items",
                    json_schema={"type": "object"},
                    supported_sync_modes=[SyncMode.full_refresh],
                ),
                sync_mode=SyncMode.full_refresh,
                destination_sync_mode=DestinationSyncMode.append,
            )
        ]
    )

    with requests_mock.Mocker() as mocker:
        mocker.get("https://api.example.invalid/items", json=[{"id": 1}])
        result = run_test_job(
            suite.create_connector(scenario),
            "read",
            connector_root=tmp_path,
            test_scenario=scenario,
            catalog=catalog,
        )

    assert [request.qs["tenant"] for request in mocker.request_history] == [["acme.example"]]
    assert [record.record.data for record in result.records] == [{"id": 1}]


class _QueuesMessagesSource:
    """A source that leaves messages in its `message_repository` when its `read` ends."""

    def __init__(self, catalog: Any, config: Any, state: Any) -> None:
        self.message_repository = _Queue()

    def read(self, logger: Any, config: Any, catalog: Any, state: Any = None) -> Any:
        yield "a record"
        self.message_repository.queued.append("a queued message")
        if config.get("fails"):
            raise ZeroDivisionError


class _Queue:
    def __init__(self) -> None:
        self.queued: list[str] = []

    def consume_queue(self) -> Any:
        while self.queued:
            yield self.queued.pop(0)


def test_read_emits_the_messages_left_in_the_queue_of_the_source_that_read(
    tmp_path: Path,
) -> None:
    suite = _suite_for(_QueuesMessagesSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={}))
    assert list(created.read(None, {}, "the catalog")) == ["a record", "a queued message"]  # type: ignore[attr-defined]
    assert created.message_repository.queued == []  # type: ignore[attr-defined]

    messages = []
    with pytest.raises(ZeroDivisionError):
        for message in created.read(None, {"fails": True}, "the catalog"):  # type: ignore[attr-defined]
            messages.append(message)
    assert messages == ["a record", "a queued message"]


class _SetsUpLoggingSource:
    """Like `FileBasedSource`, whose constructor calls `init_logger`."""

    def __init__(self, catalog: Any, config: Any, state: Any) -> None:
        self.logger = init_logger("airbyte.sets-up-logging")

    def read(self, logger: Any, config: Any, catalog: Any, state: Any = None) -> Any:
        self.logger.info("a log line of the read")
        yield from ()


def test_read_keeps_the_log_handlers_of_the_command(tmp_path: Path) -> None:
    """Setting up logging again drops the handler that captures the logs of the command."""
    suite = _suite_for(_SetsUpLoggingSource, tmp_path)
    created = suite.create_connector(ConnectorTestScenario(config_dict={}))
    records: list[logging.LogRecord] = []
    handler = logging.Handler()
    handler.emit = records.append  # type: ignore[method-assign]
    root_logger = logging.getLogger()
    root_logger.addHandler(handler)
    try:
        list(created.read(None, {}, "the catalog"))  # type: ignore[attr-defined]
        assert handler in root_logger.handlers
    finally:
        root_logger.removeHandler(handler)
    assert [record.getMessage() for record in records] == ["a log line of the read"]
