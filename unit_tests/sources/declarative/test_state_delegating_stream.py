#
# Copyright (c) 2025 Airbyte, Inc., all rights reserved.
#

import copy
import json
import logging
from unittest.mock import MagicMock

import freezegun
import pytest

from airbyte_cdk.models import (
    AirbyteStateBlob,
    AirbyteStateMessage,
    AirbyteStateType,
    AirbyteStreamState,
    ConfiguredAirbyteCatalog,
    ConfiguredAirbyteStream,
    DestinationSyncMode,
    StreamDescriptor,
    Type,
)
from airbyte_cdk.sources.declarative.concurrent_declarative_source import (
    ConcurrentDeclarativeSource,
)
from airbyte_cdk.sources.declarative.incremental import ConcurrentPerPartitionCursor
from airbyte_cdk.test.mock_http import HttpMocker, HttpRequest, HttpResponse
from airbyte_cdk.utils.traced_exception import AirbyteTracedException

_CONFIG = {"start_date": "2024-07-01T00:00:00.000Z"}
_MANIFEST = {
    "version": "6.0.0",
    "type": "DeclarativeSource",
    "check": {"type": "CheckStream", "stream_names": ["TestStream"]},
    "definitions": {
        "TestStream": {
            "type": "StateDelegatingStream",
            "name": "TestStream",
            "full_refresh_stream": {
                "type": "DeclarativeStream",
                "name": "TestStream",
                "primary_key": [],
                "schema_loader": {
                    "type": "InlineSchemaLoader",
                    "schema": {
                        "$schema": "http://json-schema.org/schema#",
                        "properties": {},
                        "type": "object",
                    },
                },
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {
                        "type": "HttpRequester",
                        "url_base": "https://api.test.com",
                        "path": "/items",
                        "http_method": "GET",
                    },
                    "record_selector": {
                        "type": "RecordSelector",
                        "extractor": {"type": "DpathExtractor", "field_path": []},
                    },
                },
                "incremental_sync": {
                    "type": "DatetimeBasedCursor",
                    "start_datetime": {
                        "datetime": "{{ format_datetime(config['start_date'], '%Y-%m-%d') }}"
                    },
                    "end_datetime": {"datetime": "{{ now_utc().strftime('%Y-%m-%d') }}"},
                    "datetime_format": "%Y-%m-%d",
                    "cursor_datetime_formats": ["%Y-%m-%d", "%Y-%m-%dT%H:%M:%S"],
                    "cursor_field": "updated_at",
                },
            },
            "incremental_stream": {
                "type": "DeclarativeStream",
                "name": "TestStream",
                "primary_key": [],
                "schema_loader": {
                    "type": "InlineSchemaLoader",
                    "schema": {
                        "$schema": "http://json-schema.org/schema#",
                        "properties": {},
                        "type": "object",
                    },
                },
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {
                        "type": "HttpRequester",
                        "url_base": "https://api.test.com",
                        "path": "/items_with_filtration",
                        "http_method": "GET",
                    },
                    "record_selector": {
                        "type": "RecordSelector",
                        "extractor": {"type": "DpathExtractor", "field_path": []},
                    },
                },
                "incremental_sync": {
                    "type": "DatetimeBasedCursor",
                    "start_datetime": {
                        "datetime": "{{ format_datetime(config['start_date'], '%Y-%m-%d') }}"
                    },
                    "end_datetime": {"datetime": "{{ now_utc().strftime('%Y-%m-%d') }}"},
                    "datetime_format": "%Y-%m-%d",
                    "cursor_datetime_formats": ["%Y-%m-%d", "%Y-%m-%dT%H:%M:%S"],
                    "cursor_granularity": "P1D",
                    "step": "P15D",
                    "cursor_field": "updated_at",
                    "start_time_option": {
                        "type": "RequestOption",
                        "field_name": "start",
                        "inject_into": "request_parameter",
                    },
                    "end_time_option": {
                        "type": "RequestOption",
                        "field_name": "end",
                        "inject_into": "request_parameter",
                    },
                },
            },
        },
    },
    "streams": [{"$ref": "#/definitions/TestStream"}],
    "spec": {
        "connection_specification": {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "required": [],
            "properties": {},
            "additionalProperties": True,
        },
        "documentation_url": "https://example.org",
        "type": "Spec",
    },
}


def to_configured_stream(
    stream,
    sync_mode=None,
    destination_sync_mode=DestinationSyncMode.append,
    cursor_field=None,
    primary_key=None,
) -> ConfiguredAirbyteStream:
    return ConfiguredAirbyteStream(
        stream=stream,
        sync_mode=sync_mode,
        destination_sync_mode=destination_sync_mode,
        cursor_field=cursor_field,
        primary_key=primary_key,
    )


def to_configured_catalog(
    configured_streams,
) -> ConfiguredAirbyteCatalog:
    return ConfiguredAirbyteCatalog(streams=configured_streams)


def create_configured_catalog(
    source: ConcurrentDeclarativeSource, config: dict
) -> ConfiguredAirbyteCatalog:
    """
    Discovers streams from the source and converts them into a configured catalog.
    """
    actual_catalog = source.discover(logger=source.logger, config=config)
    configured_streams = [
        to_configured_stream(stream, primary_key=stream.source_defined_primary_key)
        for stream in actual_catalog.streams
    ]
    return to_configured_catalog(configured_streams)


def get_records(
    source: ConcurrentDeclarativeSource,
    config: dict,
    catalog: ConfiguredAirbyteCatalog,
    state: list = None,
) -> list:
    """
    Reads records from the source given a configuration, catalog, and optional state.
    Returns a list of record data dictionaries.
    """
    return [
        message.record.data
        for message in source.read(logger=MagicMock(), config=config, catalog=catalog, state=state)
        if message.type == Type.RECORD
    ]


@freezegun.freeze_time("2024-07-15")
def test_full_refresh_retriever():
    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/items"),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
                        {"id": 2, "name": "item_2", "updated_at": "2024-07-13"},
                    ]
                )
            ),
        )

        source = ConcurrentDeclarativeSource(
            source_config=_MANIFEST, config=_CONFIG, catalog=None, state=None
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        # Test full data retrieval (without state)
        full_records = get_records(source, _CONFIG, configured_catalog)
        expected_full = [
            {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
            {"id": 2, "name": "item_2", "updated_at": "2024-07-13"},
        ]
        assert expected_full == full_records


@freezegun.freeze_time("2024-07-15")
def test_incremental_retriever():
    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(
                url="https://api.test.com/items_with_filtration?start=2024-07-13&end=2024-07-15"
            ),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 3, "name": "item_3", "updated_at": "2024-02-01"},
                        {"id": 4, "name": "item_4", "updated_at": "2024-02-01"},
                    ]
                )
            ),
        )

        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(updated_at="2024-07-13"),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=_MANIFEST, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        # Test incremental data retrieval (with state)
        incremental_records = get_records(source, _CONFIG, configured_catalog, state)
        expected_incremental = [
            {"id": 3, "name": "item_3", "updated_at": "2024-02-01"},
            {"id": 4, "name": "item_4", "updated_at": "2024-02-01"},
        ]
        assert expected_incremental == incremental_records


def _create_manifest_with_retention_period(api_retention_period: str) -> dict:
    """Create a manifest with api_retention_period set on the StateDelegatingStream."""
    manifest = copy.deepcopy(_MANIFEST)
    manifest["definitions"]["TestStream"]["api_retention_period"] = api_retention_period
    return manifest


@freezegun.freeze_time("2024-07-15")
def test_cursor_age_validation_falls_back_to_full_refresh_when_cursor_too_old():
    """Test that when cursor is older than retention period, full refresh is used."""
    manifest = _create_manifest_with_retention_period("P7D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/items"),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
                        {"id": 2, "name": "item_2", "updated_at": "2024-07-14"},
                    ]
                )
            ),
        )

        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(updated_at="2024-07-01"),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        records = get_records(source, _CONFIG, configured_catalog, state)
        expected = [
            {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
            {"id": 2, "name": "item_2", "updated_at": "2024-07-14"},
        ]
        assert expected == records


@freezegun.freeze_time("2024-07-15")
def test_cursor_age_validation_clears_state_when_falling_back_to_full_refresh():
    """Test that state is cleared when cursor is older than retention period."""
    manifest = _create_manifest_with_retention_period("P7D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/items"),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
                        {"id": 2, "name": "item_2", "updated_at": "2024-07-14"},
                    ]
                )
            ),
        )

        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(updated_at="2024-07-01"),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        all_messages = list(
            source.read(logger=MagicMock(), config=_CONFIG, catalog=configured_catalog, state=state)
        )

        state_messages = [msg for msg in all_messages if msg.type == Type.STATE]
        assert len(state_messages) > 0, "Expected at least one state message"
        first_state = state_messages[0].state.stream.stream_state
        assert first_state == AirbyteStateBlob(), (
            f"Expected first state message to be empty (clearing stale state), got: {first_state}"
        )


@freezegun.freeze_time("2024-07-15")
def test_cursor_age_validation_uses_incremental_when_cursor_within_retention():
    """Test that when cursor is within retention period, incremental sync is used."""
    manifest = _create_manifest_with_retention_period("P30D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(
                url="https://api.test.com/items_with_filtration?start=2024-07-13&end=2024-07-15"
            ),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 3, "name": "item_3", "updated_at": "2024-07-14"},
                    ]
                )
            ),
        )

        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(updated_at="2024-07-13"),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        records = get_records(source, _CONFIG, configured_catalog, state)
        expected = [
            {"id": 3, "name": "item_3", "updated_at": "2024-07-14"},
        ]
        assert expected == records


@freezegun.freeze_time("2024-07-15")
def test_cursor_age_validation_with_1_day_retention_falls_back():
    """Test cursor age validation with P1D retention period falls back to full refresh."""
    manifest = _create_manifest_with_retention_period("P1D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/items"),
            HttpResponse(body=json.dumps([{"id": 1, "updated_at": "2024-07-14"}])),
        )

        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(updated_at="2024-07-13"),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        records = get_records(source, _CONFIG, configured_catalog, state)
        assert len(records) == 1


@freezegun.freeze_time("2024-07-15")
def test_cursor_age_validation_emits_warning_when_falling_back(caplog):
    """Test that a warning is emitted when cursor is older than retention period."""
    manifest = _create_manifest_with_retention_period("P7D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/items"),
            HttpResponse(body=json.dumps([{"id": 1, "updated_at": "2024-07-14"}])),
        )

        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(updated_at="2024-07-01"),
                ),
            )
        ]

        with caplog.at_level(logging.WARNING):
            source = ConcurrentDeclarativeSource(
                source_config=manifest, config=_CONFIG, catalog=None, state=state
            )
            configured_catalog = create_configured_catalog(source, _CONFIG)
            get_records(source, _CONFIG, configured_catalog, state)

        warning_messages = [r.message for r in caplog.records if r.levelno == logging.WARNING]
        assert any(
            "TestStream" in msg and "older than" in msg and "P7D" in msg for msg in warning_messages
        ), f"Expected warning about stale cursor not found. Warnings: {warning_messages}"


@freezegun.freeze_time("2024-07-15")
def test_cursor_age_validation_with_per_partition_state_uses_global_cursor():
    """Test that per-partition state structure uses global cursor for age validation."""
    manifest = _create_manifest_with_retention_period("P7D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/items"),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
                    ]
                )
            ),
        )

        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(
                        state={"updated_at": "2024-07-01"},
                        states=[
                            {
                                "partition": {"parent_id": "1"},
                                "cursor": {"updated_at": "2024-07-10"},
                            },
                            {
                                "partition": {"parent_id": "2"},
                                "cursor": {"updated_at": "2024-07-05"},
                            },
                        ],
                        use_global_cursor=False,
                    ),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        records = get_records(source, _CONFIG, configured_catalog, state)
        assert len(records) == 1


@freezegun.freeze_time("2024-07-15")
def test_cursor_age_validation_with_per_partition_state_falls_back_to_full_refresh():
    """Test that per-partition state falls back to full refresh.

    When per-partition state is provided but the stream uses a ConcurrentCursor (not
    ConcurrentPerPartitionCursor), the cursor cannot extract a datetime from the
    per-partition format and returns None, causing a full refresh fallback.
    """
    manifest = _create_manifest_with_retention_period("P30D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/items"),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 3, "name": "item_3", "updated_at": "2024-07-14"},
                    ]
                )
            ),
        )

        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(
                        state={"updated_at": "2024-07-10"},
                        states=[
                            {
                                "partition": {"parent_id": "1"},
                                "cursor": {"updated_at": "2024-07-10"},
                            },
                        ],
                        use_global_cursor=False,
                    ),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        records = get_records(source, _CONFIG, configured_catalog, state)
        assert len(records) == 1


def _create_manifest_with_incrementing_count_cursor(api_retention_period: str) -> dict:
    """Create a manifest with IncrementingCountCursor and api_retention_period."""
    manifest = copy.deepcopy(_MANIFEST)
    manifest["definitions"]["TestStream"]["api_retention_period"] = api_retention_period

    incrementing_cursor = {
        "type": "IncrementingCountCursor",
        "cursor_field": "id",
        "start_value": 0,
    }
    manifest["definitions"]["TestStream"]["full_refresh_stream"]["incremental_sync"] = (
        incrementing_cursor
    )
    manifest["definitions"]["TestStream"]["incremental_stream"]["incremental_sync"] = (
        incrementing_cursor
    )
    return manifest


def test_cursor_age_validation_raises_error_for_incrementing_count_cursor():
    """Test that IncrementingCountCursor with api_retention_period raises ValueError."""
    manifest = _create_manifest_with_incrementing_count_cursor("P7D")

    state = [
        AirbyteStateMessage(
            type=AirbyteStateType.STREAM,
            stream=AirbyteStreamState(
                stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                stream_state=AirbyteStateBlob(id=100),
            ),
        )
    ]

    source = ConcurrentDeclarativeSource(
        source_config=manifest, config=_CONFIG, catalog=None, state=state
    )

    with pytest.raises(ValueError, match="IncrementingCountCursor"):
        source.discover(logger=MagicMock(), config=_CONFIG)


def test_cursor_age_validation_raises_error_for_unparseable_cursor():
    """Test that unparseable cursor datetime raises ValueError when api_retention_period is set."""
    manifest = _create_manifest_with_retention_period("P7D")

    state = [
        AirbyteStateMessage(
            type=AirbyteStateType.STREAM,
            stream=AirbyteStreamState(
                stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                stream_state=AirbyteStateBlob(updated_at="not-a-date"),
            ),
        )
    ]

    source = ConcurrentDeclarativeSource(
        source_config=manifest, config=_CONFIG, catalog=None, state=state
    )

    with pytest.raises(ValueError, match="not-a-date"):
        source.discover(logger=MagicMock(), config=_CONFIG)


@freezegun.freeze_time("2024-07-15")
def test_final_state_cursor_falls_back_to_full_refresh_when_state_unparseable():
    """When state is a final state (NO_CURSOR_STATE_KEY), ConcurrentCursor cannot parse it,
    so both cursors return None and the implementation falls back to full refresh as the safe default."""
    manifest = _create_manifest_with_retention_period("P7D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/items"),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 1, "name": "item_1", "updated_at": "2024-07-14"},
                    ]
                )
            ),
        )

        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(__ab_no_cursor_state_message=True),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        records = get_records(source, _CONFIG, configured_catalog, state)
        assert len(records) == 1


_PARENT_CHILD_MANIFEST: dict = {
    "version": "6.0.0",
    "type": "DeclarativeSource",
    "check": {"type": "CheckStream", "stream_names": ["ChildStream"]},
    "definitions": {
        "ParentStream": {
            "type": "StateDelegatingStream",
            "name": "ParentStream",
            "full_refresh_stream": {
                "type": "DeclarativeStream",
                "name": "ParentStream",
                "primary_key": [],
                "schema_loader": {
                    "type": "InlineSchemaLoader",
                    "schema": {
                        "$schema": "http://json-schema.org/schema#",
                        "properties": {},
                        "type": "object",
                    },
                },
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {
                        "type": "HttpRequester",
                        "url_base": "https://api.test.com",
                        "path": "/parents",
                        "http_method": "GET",
                    },
                    "record_selector": {
                        "type": "RecordSelector",
                        "extractor": {"type": "DpathExtractor", "field_path": []},
                    },
                },
                "incremental_sync": {
                    "type": "DatetimeBasedCursor",
                    "start_datetime": {
                        "datetime": "{{ format_datetime(config['start_date'], '%Y-%m-%d') }}"
                    },
                    "end_datetime": {"datetime": "{{ now_utc().strftime('%Y-%m-%d') }}"},
                    "datetime_format": "%Y-%m-%d",
                    "cursor_datetime_formats": ["%Y-%m-%d", "%Y-%m-%dT%H:%M:%S"],
                    "cursor_field": "updated_at",
                },
            },
            "incremental_stream": {
                "type": "DeclarativeStream",
                "name": "ParentStream",
                "primary_key": [],
                "schema_loader": {
                    "type": "InlineSchemaLoader",
                    "schema": {
                        "$schema": "http://json-schema.org/schema#",
                        "properties": {},
                        "type": "object",
                    },
                },
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {
                        "type": "HttpRequester",
                        "url_base": "https://api.test.com",
                        "path": "/parents_incremental",
                        "http_method": "GET",
                    },
                    "record_selector": {
                        "type": "RecordSelector",
                        "extractor": {"type": "DpathExtractor", "field_path": []},
                    },
                },
                "incremental_sync": {
                    "type": "DatetimeBasedCursor",
                    "start_datetime": {
                        "datetime": "{{ format_datetime(config['start_date'], '%Y-%m-%d') }}"
                    },
                    "end_datetime": {"datetime": "{{ now_utc().strftime('%Y-%m-%d') }}"},
                    "datetime_format": "%Y-%m-%d",
                    "cursor_datetime_formats": ["%Y-%m-%d", "%Y-%m-%dT%H:%M:%S"],
                    "cursor_granularity": "P1D",
                    "step": "P15D",
                    "cursor_field": "updated_at",
                    "start_time_option": {
                        "type": "RequestOption",
                        "field_name": "start",
                        "inject_into": "request_parameter",
                    },
                    "end_time_option": {
                        "type": "RequestOption",
                        "field_name": "end",
                        "inject_into": "request_parameter",
                    },
                },
            },
        },
        "ChildStream": {
            "type": "DeclarativeStream",
            "name": "ChildStream",
            "primary_key": [],
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {
                    "$schema": "http://json-schema.org/schema#",
                    "properties": {},
                    "type": "object",
                },
            },
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {
                    "type": "HttpRequester",
                    "url_base": "https://api.test.com",
                    "path": "/children/{{ stream_slice.parent_id }}",
                    "http_method": "GET",
                },
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "DpathExtractor", "field_path": []},
                },
                "partition_router": {
                    "type": "SubstreamPartitionRouter",
                    "parent_stream_configs": [
                        {
                            "stream": "#/definitions/ParentStream",
                            "parent_key": "id",
                            "partition_field": "parent_id",
                            "incremental_dependency": True,
                        }
                    ],
                },
            },
            "incremental_sync": {
                "type": "DatetimeBasedCursor",
                "start_datetime": {
                    "datetime": "{{ format_datetime(config['start_date'], '%Y-%m-%d') }}"
                },
                "end_datetime": {"datetime": "{{ now_utc().strftime('%Y-%m-%d') }}"},
                "datetime_format": "%Y-%m-%d",
                "cursor_datetime_formats": ["%Y-%m-%d"],
                "cursor_field": "updated_at",
            },
        },
    },
    "streams": [{"$ref": "#/definitions/ChildStream"}],
    "spec": {
        "connection_specification": {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "required": [],
            "properties": {},
            "additionalProperties": True,
        },
        "documentation_url": "https://example.org",
        "type": "Spec",
    },
}


def _create_parent_child_manifest_with_retention_period(
    api_retention_period: str,
) -> dict:
    manifest = copy.deepcopy(_PARENT_CHILD_MANIFEST)
    manifest["definitions"]["ParentStream"]["api_retention_period"] = api_retention_period
    return manifest


@freezegun.freeze_time("2024-07-15")
def test_parent_state_delegating_stream_retention_falls_back_to_full_refresh():
    """When parent StateDelegatingStream has old cursor in child state, retention triggers full refresh for parent."""
    manifest = _create_parent_child_manifest_with_retention_period("P7D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/parents"),
            HttpResponse(
                body=json.dumps([{"id": 1, "name": "parent_1", "updated_at": "2024-07-14"}])
            ),
        )
        http_mocker.get(
            HttpRequest(url="https://api.test.com/children/1"),
            HttpResponse(
                body=json.dumps([{"id": 10, "name": "child_1", "updated_at": "2024-07-14"}])
            ),
        )

        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="ChildStream", namespace=None),
                    stream_state=AirbyteStateBlob(
                        use_global_cursor=False,
                        state={"updated_at": "2024-07-14"},
                        states=[],
                        parent_state={"ParentStream": {"updated_at": "2024-06-01"}},
                        lookback_window=0,
                    ),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)
        records = get_records(source, _CONFIG, configured_catalog, state)
        assert len(records) == 1


@freezegun.freeze_time("2024-07-15")
def test_unconfigured_parent_stream_does_not_emit_state_on_retention_fallback():
    """When a parent StateDelegatingStream has stale cursor state but is NOT in the
    configured catalog (only the child is selected), no state message should be emitted
    for the parent.  Previously this would emit a state message for the parent stream,
    causing the destination to crash with 'Stream not found'."""
    manifest = _create_parent_child_manifest_with_retention_period("P7D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/parents"),
            HttpResponse(
                body=json.dumps([{"id": 1, "name": "parent_1", "updated_at": "2024-07-14"}])
            ),
        )
        http_mocker.get(
            HttpRequest(url="https://api.test.com/children/1"),
            HttpResponse(
                body=json.dumps([{"id": 10, "name": "child_1", "updated_at": "2024-07-14"}])
            ),
        )

        # ParentStream has stale state (older than 7 days) but ParentStream is NOT
        # in the configured catalog — only ChildStream is selected.
        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="ParentStream", namespace=None),
                    stream_state=AirbyteStateBlob(updated_at="2024-06-01"),
                ),
            ),
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="ChildStream", namespace=None),
                    stream_state=AirbyteStateBlob(
                        use_global_cursor=False,
                        state={"updated_at": "2024-07-14"},
                        states=[],
                        parent_state={"ParentStream": {"updated_at": "2024-06-01"}},
                        lookback_window=0,
                    ),
                ),
            ),
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        all_messages = list(
            source.read(logger=MagicMock(), config=_CONFIG, catalog=configured_catalog, state=state)
        )

        # No state message should reference ParentStream since it's not in the catalog
        state_messages = [msg for msg in all_messages if msg.type == Type.STATE]
        parent_state_messages = [
            msg
            for msg in state_messages
            if msg.state.stream.stream_descriptor.name == "ParentStream"
        ]
        assert len(parent_state_messages) == 0, (
            f"Expected no state messages for unconfigured ParentStream, "
            f"but got {len(parent_state_messages)}: {parent_state_messages}"
        )


@freezegun.freeze_time("2024-07-15")
def test_retention_with_interpolated_period_enabled():
    """Test that Jinja-interpolated api_retention_period resolves and triggers full refresh when cursor is stale."""
    manifest = _create_manifest_with_retention_period(
        "{{ 'P7D' if 'TestStream' in config.get('api_retention_streams', []) else '' }}"
    )
    config = {**_CONFIG, "api_retention_streams": ["TestStream"]}

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/items"),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
                        {"id": 2, "name": "item_2", "updated_at": "2024-07-14"},
                    ]
                )
            ),
        )

        # State with cursor older than 7 days → should fall back to full refresh
        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(updated_at="2024-07-01"),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=config, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, config)

        records = get_records(source, config, configured_catalog, state)
        expected = [
            {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
            {"id": 2, "name": "item_2", "updated_at": "2024-07-14"},
        ]
        assert expected == records


@freezegun.freeze_time("2024-07-15")
def test_retention_with_interpolated_period_disabled():
    """Test that Jinja-interpolated api_retention_period resolves to empty string → skips validation."""
    manifest = _create_manifest_with_retention_period(
        "{{ 'P7D' if 'TestStream' in config.get('api_retention_streams', []) else '' }}"
    )
    # TestStream is NOT in the list → retention period resolves to empty string
    config = {**_CONFIG, "api_retention_streams": ["OtherStream"]}

    with HttpMocker() as http_mocker:
        # When retention is disabled, incremental stream is used (items_with_filtration)
        http_mocker.get(
            HttpRequest(
                url="https://api.test.com/items_with_filtration?start=2024-07-01&end=2024-07-15"
            ),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
                        {"id": 2, "name": "item_2", "updated_at": "2024-07-14"},
                    ]
                )
            ),
        )

        # State with cursor older than 7 days, but validation is disabled
        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(updated_at="2024-07-01"),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=config, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, config)

        all_messages = list(
            source.read(logger=MagicMock(), config=config, catalog=configured_catalog, state=state)
        )

        # Should NOT emit a state-reset message since retention validation is skipped
        state_messages = [msg for msg in all_messages if msg.type == Type.STATE]
        reset_messages = [
            msg for msg in state_messages if msg.state.stream.stream_state == AirbyteStateBlob()
        ]
        assert len(reset_messages) == 0, (
            f"Expected no state-reset messages when retention validation is disabled, "
            f"but got {len(reset_messages)}"
        )


@freezegun.freeze_time("2024-07-15")
def test_retention_with_plain_string_unchanged():
    """Regression guard: plain string api_retention_period still works after interpolation support."""
    manifest = _create_manifest_with_retention_period("P7D")

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/items"),
            HttpResponse(
                body=json.dumps(
                    [
                        {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
                        {"id": 2, "name": "item_2", "updated_at": "2024-07-14"},
                    ]
                )
            ),
        )

        # State with cursor older than 7 days → should fall back to full refresh
        state = [
            AirbyteStateMessage(
                type=AirbyteStateType.STREAM,
                stream=AirbyteStreamState(
                    stream_descriptor=StreamDescriptor(name="TestStream", namespace=None),
                    stream_state=AirbyteStateBlob(updated_at="2024-07-01"),
                ),
            )
        ]
        source = ConcurrentDeclarativeSource(
            source_config=manifest, config=_CONFIG, catalog=None, state=state
        )
        configured_catalog = create_configured_catalog(source, _CONFIG)

        records = get_records(source, _CONFIG, configured_catalog, state)
        expected = [
            {"id": 1, "name": "item_1", "updated_at": "2024-07-13"},
            {"id": 2, "name": "item_2", "updated_at": "2024-07-14"},
        ]
        assert expected == records


def _substream_delegating_manifest() -> dict:
    """The full refresh stream reads one request per parent with a global cursor."""
    manifest = copy.deepcopy(_MANIFEST)
    full_refresh_stream = manifest["definitions"]["TestStream"]["full_refresh_stream"]
    parent_stream = copy.deepcopy(full_refresh_stream)
    parent_stream["name"] = "Parents"
    parent_stream["retriever"]["requester"]["path"] = "/parents"
    del parent_stream["incremental_sync"]
    full_refresh_stream["retriever"]["requester"]["path"] = (
        "/parents/{{ stream_partition.parent_id }}/items"
    )
    full_refresh_stream["retriever"]["requester"]["error_handler"] = {
        "type": "DefaultErrorHandler",
        "max_retries": 0,
    }
    full_refresh_stream["retriever"]["partition_router"] = {
        "type": "SubstreamPartitionRouter",
        "parent_stream_configs": [
            {
                "type": "ParentStreamConfig",
                "parent_key": "id",
                "partition_field": "parent_id",
                "stream": parent_stream,
            }
        ],
    }
    full_refresh_stream["incremental_sync"]["global_substream_cursor"] = True
    return manifest


@freezegun.freeze_time("2024-07-15")
def test_interrupted_full_refresh_substream_is_read_again_by_the_next_attempt(mocker):
    """
    A state without a cursor value would make the next attempt select the incremental stream, which never reads the
    parents that the first attempt missed.
    """
    mocker.patch.object(ConcurrentPerPartitionCursor, "STATE_EMIT_INTERVAL_SECONDS", -1)
    manifest = _substream_delegating_manifest()
    items = {
        parent_id: [{"id": parent_id, "updated_at": f"2024-07-0{parent_id}"}]
        for parent_id in (1, 2, 3)
    }

    def read(state, failed_parent=None):
        with HttpMocker() as http_mocker:
            http_mocker.get(
                HttpRequest(url="https://api.test.com/parents"),
                HttpResponse(body=json.dumps([{"id": parent_id} for parent_id in items])),
            )
            for parent_id, records in items.items():
                http_mocker.get(
                    HttpRequest(url=f"https://api.test.com/parents/{parent_id}/items"),
                    HttpResponse(
                        body=json.dumps(records),
                        status_code=500 if parent_id == failed_parent else 200,
                    ),
                )
            source = ConcurrentDeclarativeSource(
                source_config=manifest, config=_CONFIG, catalog=None, state=state
            )
            catalog = create_configured_catalog(source, _CONFIG)
            messages = []
            try:
                for message in source.read(MagicMock(), _CONFIG, catalog, state):
                    messages.append(message)
            except AirbyteTracedException:
                assert failed_parent
            return (
                [message.record.data["id"] for message in messages if message.type == Type.RECORD],
                [message.state for message in messages if message.type == Type.STATE],
            )

    records, states = read(state=None, failed_parent=3)
    assert sorted(records) == [1, 2]
    assert states == []

    records, states = read(state=states)
    assert sorted(records) == [1, 2, 3]
    assert states[-1].stream.stream_state.state == {"updated_at": "2024-07-03"}
