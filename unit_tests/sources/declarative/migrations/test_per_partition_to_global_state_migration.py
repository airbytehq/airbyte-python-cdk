#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import copy
import json
from typing import Any, Callable, List, Mapping, Optional

import freezegun
import pytest

from airbyte_cdk.models import (
    AirbyteMessage,
    AirbyteStateBlob,
    AirbyteStateMessage,
    AirbyteStateType,
    AirbyteStream,
    AirbyteStreamState,
    ConfiguredAirbyteCatalog,
    ConfiguredAirbyteStream,
    DestinationSyncMode,
    StreamDescriptor,
    SyncMode,
    Type,
)
from airbyte_cdk.sources.declarative.concurrent_declarative_source import (
    ConcurrentDeclarativeSource,
)
from airbyte_cdk.sources.declarative.migrations.per_partition_to_global_state_migration import (
    PerPartitionToGlobalStateMigration,
)
from airbyte_cdk.test.mock_http import HttpMocker, HttpRequest, HttpResponse

_PER_PARTITION_STATE = {
    "use_global_cursor": False,
    "states": [
        {"partition": {"id": "a"}, "cursor": {"updated_at": "2024-08-01"}},
        {"partition": {"id": "b"}, "cursor": {"updated_at": "2024-08-18"}},
    ],
    "state": {"updated_at": "2024-08-20"},
    "lookback_window": 86400,
    "parent_state": {"parents": {"updated_at": "2024-08-19"}},
}


def test_migrate_keeps_the_global_state_and_drops_the_per_partition_entries() -> None:
    migration = PerPartitionToGlobalStateMigration()

    assert migration.should_migrate(_PER_PARTITION_STATE)
    assert migration.migrate(_PER_PARTITION_STATE) == {
        "use_global_cursor": True,
        "state": {"updated_at": "2024-08-20"},
        "lookback_window": 86400,
        "parent_state": {"parents": {"updated_at": "2024-08-19"}},
    }


def test_migrate_omits_keys_the_input_state_does_not_have() -> None:
    state = {
        "use_global_cursor": False,
        "states": [{"partition": {"id": "a"}, "cursor": {"updated_at": "2024-08-01"}}],
        "state": {"updated_at": "2024-08-20"},
    }

    assert PerPartitionToGlobalStateMigration().migrate(state) == {
        "use_global_cursor": True,
        "state": {"updated_at": "2024-08-20"},
    }


def test_migrated_state_is_not_migrated_again() -> None:
    migration = PerPartitionToGlobalStateMigration()

    assert not migration.should_migrate(migration.migrate(_PER_PARTITION_STATE))


@pytest.mark.parametrize(
    "stream_state",
    [
        pytest.param({}, id="no_state"),
        pytest.param(
            {"use_global_cursor": True, "state": {"updated_at": "2024-08-20"}},
            id="already_global",
        ),
        pytest.param(
            {
                "use_global_cursor": False,
                "states": [{"partition": {"id": "a"}, "cursor": {"updated_at": "2024-08-01"}}],
            },
            id="per_partition_without_global_state",
        ),
        pytest.param(
            {"use_global_cursor": False, "states": [], "state": {}},
            id="empty_global_state",
        ),
        pytest.param({"updated_at": "2024-08-20"}, id="plain_cursor_state"),
        pytest.param({"a": {"updated_at": "2024-08-01"}}, id="legacy_per_partition_state"),
    ],
)
def test_state_that_is_not_per_partition_with_a_global_state_is_left_unchanged(
    stream_state: Mapping[str, Any],
) -> None:
    assert not PerPartitionToGlobalStateMigration().should_migrate(stream_state)


def _without_partition_router(stream: dict[str, Any]) -> None:
    del stream["retriever"]["partition_router"]
    del stream["retriever"]["requester"]["request_parameters"]


def _with_incrementing_count_cursor(stream: dict[str, Any]) -> None:
    _without_partition_router(stream)
    stream["incremental_sync"] = {"type": "IncrementingCountCursor", "cursor_field": "id"}


def _without_incremental_sync(stream: dict[str, Any]) -> None:
    del stream["incremental_sync"]


@pytest.mark.parametrize(
    "make_incompatible, error",
    [
        # A DatetimeBasedCursor without a partition router gets a ConcurrentCursor, which ignores the migrated
        # `state` key and would silently restart from start_datetime.
        pytest.param(_without_partition_router, "partition_router", id="no_partition_router"),
        pytest.param(
            _with_incrementing_count_cursor, "DatetimeBasedCursor", id="incrementing_count_cursor"
        ),
        pytest.param(_without_incremental_sync, "DatetimeBasedCursor", id="no_incremental_sync"),
    ],
)
def test_the_migration_is_rejected_on_streams_whose_cursor_cannot_read_the_migrated_state(
    make_incompatible: Callable[[dict[str, Any]], None], error: str
) -> None:
    stream = copy.deepcopy(_child_stream([{"type": "PerPartitionToGlobalStateMigration"}]))
    make_incompatible(stream)

    with pytest.raises(ValueError, match=error):
        _source(stream, _PER_PARTITION_STATE).streams({})


def _child_stream(state_migrations: Optional[List[Mapping[str, Any]]]) -> Mapping[str, Any]:
    stream: dict[str, Any] = {
        "type": "DeclarativeStream",
        "name": "children",
        "primary_key": ["id", "updated_at"],
        "retriever": {
            "type": "SimpleRetriever",
            "requester": {
                "type": "HttpRequester",
                "url": "https://api.example.com/children",
                "http_method": "GET",
                "request_parameters": {"ids": "{{ stream_partition['id'] | join(',') }}"},
            },
            "record_selector": {
                "type": "RecordSelector",
                "extractor": {"type": "DpathExtractor", "field_path": []},
            },
            "partition_router": {
                "type": "GroupingPartitionRouter",
                "group_size": 2,
                "underlying_partition_router": {
                    "type": "SubstreamPartitionRouter",
                    "parent_stream_configs": [
                        {
                            "type": "ParentStreamConfig",
                            "parent_key": "id",
                            "partition_field": "id",
                            "stream": {
                                "type": "DeclarativeStream",
                                "name": "parents",
                                "primary_key": "id",
                                "retriever": {
                                    "type": "SimpleRetriever",
                                    "requester": {
                                        "type": "HttpRequester",
                                        "url": "https://api.example.com/parents",
                                        "http_method": "GET",
                                        "use_cache": False,
                                    },
                                    "record_selector": {
                                        "type": "RecordSelector",
                                        "extractor": {"type": "DpathExtractor", "field_path": []},
                                    },
                                },
                                "schema_loader": {
                                    "type": "InlineSchemaLoader",
                                    "schema": {"type": "object", "properties": {}},
                                },
                            },
                        }
                    ],
                },
            },
        },
        "incremental_sync": {
            "type": "DatetimeBasedCursor",
            "start_datetime": {"datetime": "2024-07-01"},
            "end_datetime": {"datetime": "{{ now_utc().strftime('%Y-%m-%d') }}"},
            "datetime_format": "%Y-%m-%d",
            "cursor_field": "updated_at",
            "start_time_option": {
                "type": "RequestOption",
                "inject_into": "request_parameter",
                "field_name": "since",
            },
        },
        "schema_loader": {
            "type": "InlineSchemaLoader",
            "schema": {"type": "object", "properties": {}},
        },
    }
    if state_migrations is not None:
        stream["state_migrations"] = state_migrations
    return stream


_CATALOG = ConfiguredAirbyteCatalog(
    streams=[
        ConfiguredAirbyteStream(
            stream=AirbyteStream(
                name="children", json_schema={}, supported_sync_modes=[SyncMode.incremental]
            ),
            sync_mode=SyncMode.incremental,
            destination_sync_mode=DestinationSyncMode.append,
        )
    ]
)


def _state(stream_state: Mapping[str, Any]) -> List[AirbyteStateMessage]:
    return [
        AirbyteStateMessage(
            type=AirbyteStateType.STREAM,
            stream=AirbyteStreamState(
                stream_descriptor=StreamDescriptor(name="children", namespace=None),
                stream_state=AirbyteStateBlob(**copy.deepcopy(stream_state)),
            ),
        )
    ]


def _source(
    stream: Mapping[str, Any], stream_state: Mapping[str, Any]
) -> ConcurrentDeclarativeSource:
    manifest = {
        "version": "6.0.0",
        "streams": [stream],
        "check": {"type": "CheckStream", "stream_names": ["children"]},
    }
    return ConcurrentDeclarativeSource(
        source_config=manifest, config={}, catalog=_CATALOG, state=_state(stream_state)
    )


def _read_children(
    state_migrations: Optional[List[Mapping[str, Any]]], stream_state: Mapping[str, Any]
) -> tuple[List[Mapping[str, Any]], Mapping[str, Any]]:
    source = _source(_child_stream(state_migrations), stream_state)
    catalog = _CATALOG
    state = _state(stream_state)

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest("https://api.example.com/parents"),
            HttpResponse(json.dumps([{"id": "a"}, {"id": "b"}, {"id": "c"}]), 200),
        )
        # The saved global state minus the one-day lookback, for both groups.
        for ids in ("a,b", "c"):
            http_mocker.get(
                HttpRequest(
                    "https://api.example.com/children",
                    query_params={"ids": ids, "since": "2024-08-19"},
                ),
                HttpResponse(
                    json.dumps(
                        [
                            {"id": f"{child}-1", "updated_at": "2024-09-01"}
                            for child in ids.split(",")
                        ]
                    ),
                    200,
                ),
            )
        messages: List[AirbyteMessage] = list(
            source.read(logger=source.logger, config={}, catalog=catalog, state=state)
        )

    records = [
        message.record.data
        for message in messages
        if message.type == Type.RECORD and message.record.stream == "children"
    ]
    final_state = [
        message.state.stream.stream_state.__dict__
        for message in messages
        if message.type == Type.STATE and message.state.stream.stream_descriptor.name == "children"
    ][-1]
    return records, final_state


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_grouped_stream_with_the_migration_reads_from_the_global_state_and_keeps_one_cursor() -> (
    None
):
    records, final_state = _read_children(
        [{"type": "PerPartitionToGlobalStateMigration"}], _PER_PARTITION_STATE
    )

    assert sorted(record["id"] for record in records) == ["a-1", "b-1", "c-1"]
    assert final_state["use_global_cursor"] is True
    assert "states" not in final_state
    assert final_state["state"] == {"updated_at": "2024-09-01"}


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_grouped_stream_without_the_migration_keeps_the_saved_per_partition_state() -> None:
    records, final_state = _read_children(None, _PER_PARTITION_STATE)

    assert sorted(record["id"] for record in records) == ["a-1", "b-1", "c-1"]
    assert final_state["use_global_cursor"] is False
    partitions = [entry["partition"]["id"] for entry in final_state["states"]]
    assert "a" in partitions and ["a", "b"] in partitions
