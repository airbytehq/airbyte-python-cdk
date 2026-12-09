#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import copy
import json
from typing import Any, Callable, List, Mapping, Optional
from unittest.mock import MagicMock

import freezegun
import pytest

import airbyte_cdk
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
from airbyte_cdk.sources.declarative.models import (
    AsyncRetriever as AsyncRetrieverModel,
)
from airbyte_cdk.sources.declarative.models import (
    CustomRetriever as CustomRetrieverModel,
)
from airbyte_cdk.sources.declarative.models import (
    DatetimeBasedCursor as DatetimeBasedCursorModel,
)
from airbyte_cdk.sources.declarative.models import (
    DeclarativeStream as DeclarativeStreamModel,
)
from airbyte_cdk.sources.declarative.models import (
    GroupingPartitionRouter as GroupingPartitionRouterModel,
)
from airbyte_cdk.sources.declarative.models import (
    ListPartitionRouter as ListPartitionRouterModel,
)
from airbyte_cdk.sources.declarative.models import (
    PerPartitionToGlobalStateMigration as PerPartitionToGlobalStateMigrationModel,
)
from airbyte_cdk.sources.declarative.models import (
    SimpleRetriever as SimpleRetrieverModel,
)
from airbyte_cdk.sources.declarative.parsers.model_to_component_factory import (
    ModelToComponentFactory,
)
from airbyte_cdk.sources.streams.concurrent.state_converters.datetime_stream_state_converter import (
    CustomFormatConcurrentStreamStateConverter,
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


def _migration(datetime_format: str = "%Y-%m-%d") -> PerPartitionToGlobalStateMigration:
    converter = CustomFormatConcurrentStreamStateConverter(datetime_format)
    return PerPartitionToGlobalStateMigration(
        cursor_field="updated_at",
        parse_cursor_value=converter.parse_timestamp,
        format_cursor_value=converter.output_format,
    )


def test_the_migration_is_exported_from_the_top_level_package() -> None:
    assert "PerPartitionToGlobalStateMigration" in airbyte_cdk.__all__
    assert airbyte_cdk.PerPartitionToGlobalStateMigration is PerPartitionToGlobalStateMigration


def test_migrate_starts_from_the_oldest_cursor_and_drops_the_per_partition_entries() -> None:
    migration = _migration()

    assert migration.should_migrate(_PER_PARTITION_STATE)
    # Partition "a" is behind the global state: it may not have been read in the last completed sync.
    assert migration.migrate(_PER_PARTITION_STATE) == {
        "use_global_cursor": True,
        "state": {"updated_at": "2024-08-01"},
        "lookback_window": 86400,
        "parent_state": {"parents": {"updated_at": "2024-08-19"}},
    }


def test_migrate_keeps_the_global_state_when_no_partition_is_behind_it() -> None:
    state = {
        "use_global_cursor": False,
        "states": [
            {"partition": {"id": "a"}, "cursor": {"updated_at": "2024-08-25"}},
            {"partition": {"id": "b"}, "cursor": {"updated_at": "2024-08-21"}},
        ],
        "state": {"updated_at": "2024-08-20"},
    }

    assert _migration().migrate(state) == {
        "use_global_cursor": True,
        "state": {"updated_at": "2024-08-20"},
    }


@pytest.mark.parametrize(
    "partition_cursor_value",
    [
        # "1000" sorts before "999" as text, so this only passes when values are compared as datetimes.
        pytest.param("999", id="string_epoch"),
        pytest.param(999, id="int_epoch"),
    ],
)
def test_migrate_picks_the_chronologically_oldest_value(partition_cursor_value: Any) -> None:
    state = {
        "use_global_cursor": False,
        "states": [{"partition": {"id": "a"}, "cursor": {"updated_at": partition_cursor_value}}],
        "state": {"updated_at": "1000"},
    }

    # The oldest value is written back in the stream's datetime_format.
    assert _migration("%s").migrate(state)["state"] == {"updated_at": "999"}


def test_migrate_compares_every_partition_not_only_the_first() -> None:
    state = {
        "use_global_cursor": False,
        "states": [
            {"partition": {"id": "a"}, "cursor": {"updated_at": "2024-08-18"}},
            {"partition": {"id": "b"}, "cursor": {"updated_at": "2024-08-19"}},
            {"partition": {"id": "c"}, "cursor": {"updated_at": "2024-08-01"}},
        ],
        "state": {"updated_at": "2024-08-20"},
    }

    assert _migration().migrate(state)["state"] == {"updated_at": "2024-08-01"}


@pytest.mark.parametrize(
    "stream_state, reason",
    [
        pytest.param(
            {"states": [{"partition": {"id": "a"}, "cursor": {"updated_at": "2024-08-01"}}]},
            "it has no global `state` yet",
            id="no_global_state",
        ),
        pytest.param(
            {**_PER_PARTITION_STATE, "state": {}},
            "it has no global `state` yet",
            id="empty_global_state",
        ),
        pytest.param(
            # LegacyToPerPartitionStateMigration output: the move happens on the following sync.
            {"states": [{"partition": {"id": "a"}, "cursor": {"updated_at": "2024-08-01"}}]},
            "it has no global `state` yet",
            id="legacy_to_per_partition_output",
        ),
        pytest.param(
            {**_PER_PARTITION_STATE, "states": 5},
            "its per-partition `states` is not a list",
            id="states_not_a_list",
        ),
        pytest.param(
            {**_PER_PARTITION_STATE, "state": {"created_at": "2024-08-20"}},
            "its global `state` has no `updated_at` value",
            id="global_state_keyed_by_another_field",
        ),
        pytest.param(
            {**_PER_PARTITION_STATE, "states": [{"partition": {"id": "a"}, "cursor": {}}]},
            "a partition has no `updated_at` value",
            id="partition_without_cursor_value",
        ),
        pytest.param(
            {
                **_PER_PARTITION_STATE,
                "states": [{"partition": {"id": "a"}, "cursor": {"updated_at": "not a date"}}],
            },
            "a saved `updated_at` value cannot be parsed",
            id="unparseable_value",
        ),
    ],
)
def test_state_the_migration_declines_is_logged_with_the_stream_and_reason(
    stream_state: Mapping[str, Any], reason: str, caplog: pytest.LogCaptureFixture
) -> None:
    migration = _factory_migration(_GROUPED_RETRIEVER, _datetime_cursor())

    with caplog.at_level("INFO", logger="airbyte"):
        assert not migration.should_migrate({"use_global_cursor": False, **stream_state})

    assert f"stream `children` was not moved to the global cursor because {reason}" in caplog.text


def test_migrated_state_is_not_migrated_again() -> None:
    migration = _migration()

    assert not migration.should_migrate(migration.migrate(_PER_PARTITION_STATE))


def test_state_without_the_use_global_cursor_flag_is_migrated() -> None:
    state = {
        key: value for key, value in _PER_PARTITION_STATE.items() if key != "use_global_cursor"
    }

    assert _migration().should_migrate(state)
    assert _migration().migrate(state)["use_global_cursor"] is True


@pytest.mark.parametrize(
    "stream_state",
    [
        pytest.param({}, id="no_state"),
        pytest.param(
            {"use_global_cursor": True, "state": {"updated_at": "2024-08-20"}},
            id="already_global",
        ),
        pytest.param(
            {**_PER_PARTITION_STATE, "use_global_cursor": True},
            id="global_flag_with_per_partition_entries",
        ),
        pytest.param(
            {key: value for key, value in _PER_PARTITION_STATE.items() if key != "states"},
            id="global_state_without_per_partition_entries",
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
        pytest.param(
            {
                **_PER_PARTITION_STATE,
                "states": [{"partition": {"id": "a"}, "cursor": {"updated_at": "not a date"}}],
            },
            id="unparseable_partition_cursor",
        ),
        pytest.param(
            {**_PER_PARTITION_STATE, "states": [{"partition": {"id": "a"}, "cursor": {}}]},
            id="empty_partition_cursor",
        ),
        pytest.param(
            {**_PER_PARTITION_STATE, "states": [{"partition": {"id": "a"}}]},
            id="partition_without_cursor",
        ),
        pytest.param(
            {
                **_PER_PARTITION_STATE,
                "states": [{"partition": {"id": "a"}, "cursor": {"updated_at": 20240801}}],
            },
            id="int_partition_cursor_with_a_text_format",
        ),
        pytest.param({**_PER_PARTITION_STATE, "state": None}, id="null_global_state"),
        pytest.param(
            {**_PER_PARTITION_STATE, "states": [{"partition": {"id": "a"}, "cursor": None}]},
            id="null_partition_cursor",
        ),
        pytest.param({**_PER_PARTITION_STATE, "states": {"a": 1}}, id="states_not_a_list"),
        pytest.param({**_PER_PARTITION_STATE, "states": ["a"]}, id="partition_entry_not_a_mapping"),
        pytest.param(
            {
                **_PER_PARTITION_STATE,
                "states": [{"partition": {"id": "a"}, "cursor": "updated_at"}],
            },
            id="partition_cursor_not_a_mapping",
        ),
        pytest.param(
            {**_PER_PARTITION_STATE, "state": "updated_at"}, id="global_state_not_a_mapping"
        ),
        pytest.param({"updated_at": "2024-08-20"}, id="plain_cursor_state"),
        pytest.param({"a": {"updated_at": "2024-08-01"}}, id="legacy_per_partition_state"),
    ],
)
def test_state_the_migration_cannot_safely_move_is_left_unchanged(
    stream_state: Mapping[str, Any],
) -> None:
    assert not _migration().should_migrate(stream_state)


def _datetime_cursor(**overrides: Any) -> DatetimeBasedCursorModel:
    return DatetimeBasedCursorModel.parse_obj(
        {
            "type": "DatetimeBasedCursor",
            "start_datetime": "2024-07-01",
            "datetime_format": "%Y-%m-%d",
            "cursor_field": "updated_at",
            **overrides,
        }
    )


@pytest.mark.parametrize(
    "retriever, incremental_sync",
    [
        pytest.param(
            AsyncRetrieverModel.construct(
                partition_router=GroupingPartitionRouterModel.construct()
            ),
            _datetime_cursor(),
            id="async_retriever_with_grouping_router",
        ),
        pytest.param(
            CustomRetrieverModel.construct(partition_router={"type": "GroupingPartitionRouter"}),
            _datetime_cursor(),
            id="custom_retriever_with_grouping_router",
        ),
        pytest.param(
            SimpleRetrieverModel.construct(partition_router=ListPartitionRouterModel.construct()),
            _datetime_cursor(global_substream_cursor=True),
            id="global_substream_cursor",
        ),
    ],
)
def test_factory_builds_the_migration_on_streams_with_a_global_cursor(
    retriever: Any, incremental_sync: DatetimeBasedCursorModel
) -> None:
    migration = _factory_migration(retriever, incremental_sync)

    assert migration.migrate(_PER_PARTITION_STATE)["state"] == {"updated_at": "2024-08-01"}


def _factory_migration(
    retriever: Any,
    incremental_sync: DatetimeBasedCursorModel,
    factory: Optional[ModelToComponentFactory] = None,
) -> PerPartitionToGlobalStateMigration:
    stream = MagicMock(
        spec=DeclarativeStreamModel, retriever=retriever, incremental_sync=incremental_sync
    )
    stream.name = "children"
    return (factory or ModelToComponentFactory()).create_per_partition_to_global_state_migration(
        PerPartitionToGlobalStateMigrationModel(type="PerPartitionToGlobalStateMigration"),
        {},
        declarative_stream=stream,
    )


_GROUPED_RETRIEVER = SimpleRetrieverModel.construct(
    partition_router=GroupingPartitionRouterModel.construct()
)


def test_factory_resolves_an_interpolated_cursor_field_and_every_cursor_datetime_format() -> None:
    incremental_sync = _datetime_cursor(
        cursor_field="{{ parameters.cursor }}",
        cursor_datetime_formats=["%Y-%m-%dT%H:%M:%SZ"],
        **{"$parameters": {"cursor": "modified_at"}},
    )
    state = {
        "use_global_cursor": False,
        "states": [{"partition": {"id": "a"}, "cursor": {"modified_at": "2024-08-01T00:00:00Z"}}],
        "state": {"modified_at": "2024-08-20"},
    }

    migration = _factory_migration(_GROUPED_RETRIEVER, incremental_sync)

    # The value saved in a cursor_datetime_formats format is written back in the datetime_format.
    assert migration.migrate(state)["state"] == {"modified_at": "2024-08-01"}


def test_factory_uses_the_stream_datetime_format() -> None:
    state = {
        "use_global_cursor": False,
        "states": [{"partition": {"id": "a"}, "cursor": {"updated_at": "999"}}],
        "state": {"updated_at": "1000"},
    }

    migration = _factory_migration(_GROUPED_RETRIEVER, _datetime_cursor(datetime_format="%s"))

    assert migration.migrate(state)["state"] == {"updated_at": "999"}


@pytest.mark.parametrize(
    "partition_cursor_value",
    [
        pytest.param("9" * 20, id="out_of_range"),
        pytest.param(None, id="null"),
        pytest.param("999.5", id="float_string"),
        pytest.param("1" + "0" * 17, id="os_error"),
    ],
)
def test_an_unusable_epoch_cursor_leaves_state_unchanged(partition_cursor_value: Any) -> None:
    state = {
        "use_global_cursor": False,
        "states": [{"partition": {"id": "a"}, "cursor": {"updated_at": partition_cursor_value}}],
        "state": {"updated_at": "1000"},
    }

    assert not _migration("%s").should_migrate(state)


def test_an_epoch_saved_as_a_number_is_parsed_like_the_runtime_cursor() -> None:
    state = {
        "use_global_cursor": False,
        "states": [{"partition": {"id": "a"}, "cursor": {"updated_at": 999.5}}],
        "state": {"updated_at": "1000"},
    }

    assert _migration("%s").migrate(state)["state"] == {"updated_at": "999"}


def test_null_per_partition_entries_migrate_from_the_global_state() -> None:
    state = {**_PER_PARTITION_STATE, "states": None}

    assert _migration().migrate(state)["state"] == {"updated_at": "2024-08-20"}


def _catalog_choosing_created_at() -> ConfiguredAirbyteCatalog:
    return ConfiguredAirbyteCatalog(
        streams=[
            ConfiguredAirbyteStream(
                stream=AirbyteStream(
                    name="children", json_schema={}, supported_sync_modes=[SyncMode.incremental]
                ),
                sync_mode=SyncMode.incremental,
                destination_sync_mode=DestinationSyncMode.append,
                cursor_field=["created_at"],
            )
        ]
    )


def test_factory_uses_the_cursor_field_chosen_in_the_catalog() -> None:
    state = {
        "use_global_cursor": False,
        "states": [{"partition": {"id": "a"}, "cursor": {"created_at": "2024-08-01"}}],
        "state": {"created_at": "2024-08-20"},
    }

    migration = _factory_migration(
        _GROUPED_RETRIEVER,
        _datetime_cursor(allow_catalog_defined_cursor_field=True),
        ModelToComponentFactory(configured_catalog=_catalog_choosing_created_at()),
    )

    assert migration.migrate(state)["state"] == {"created_at": "2024-08-01"}


def test_factory_ignores_the_catalog_cursor_field_unless_the_stream_allows_it() -> None:
    migration = _factory_migration(
        _GROUPED_RETRIEVER,
        _datetime_cursor(),
        ModelToComponentFactory(configured_catalog=_catalog_choosing_created_at()),
    )

    assert migration.migrate(_PER_PARTITION_STATE)["state"] == {"updated_at": "2024-08-01"}


def _without_partition_router(stream: dict[str, Any]) -> None:
    del stream["retriever"]["partition_router"]
    del stream["retriever"]["requester"]["request_parameters"]


def _with_incrementing_count_cursor(stream: dict[str, Any]) -> None:
    _without_partition_router(stream)
    stream["incremental_sync"] = {"type": "IncrementingCountCursor", "cursor_field": "id"}


def _without_incremental_sync(stream: dict[str, Any]) -> None:
    del stream["incremental_sync"]


def _with_ungrouped_partitions(stream: dict[str, Any]) -> None:
    router = stream["retriever"]["partition_router"]
    stream["retriever"]["partition_router"] = router["underlying_partition_router"]


def _with_incremental_dependency(stream: dict[str, Any]) -> None:
    parent_config = stream["retriever"]["partition_router"]["underlying_partition_router"][
        "parent_stream_configs"
    ][0]
    parent_config["incremental_dependency"] = True
    parent_config["stream"]["incremental_sync"] = {
        "type": "DatetimeBasedCursor",
        "start_datetime": {"datetime": "2024-07-01"},
        "end_datetime": {"datetime": "{{ now_utc().strftime('%Y-%m-%d') }}"},
        "datetime_format": "%Y-%m-%d",
        "cursor_field": "updated_at",
        "start_time_option": {
            "type": "RequestOption",
            "inject_into": "request_parameter",
            "field_name": "psince",
        },
    }


def _with_global_substream_cursor(stream: dict[str, Any]) -> None:
    _with_ungrouped_partitions(stream)
    stream["incremental_sync"]["global_substream_cursor"] = True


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
        # A plain per-partition stream would stay global even after the migration is removed.
        pytest.param(_with_ungrouped_partitions, "global cursor", id="per_partition_manifest"),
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
    state_migrations: Optional[List[Mapping[str, Any]]],
    stream_state: Mapping[str, Any],
    since: str,
    customize_stream: Optional[Callable[[dict[str, Any]], None]] = None,
    requested_ids: tuple[str, ...] = ("a,b", "c"),
    parents_query: Optional[Mapping[str, str]] = None,
    parent_ids: tuple[str, ...] = ("a", "b", "c"),
) -> tuple[List[Mapping[str, Any]], Mapping[str, Any]]:
    stream = copy.deepcopy(dict(_child_stream(state_migrations)))
    if customize_stream:
        customize_stream(stream)
    source = _source(stream, stream_state)
    catalog = _CATALOG
    state = _state(stream_state)

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest("https://api.example.com/parents", query_params=parents_query),
            HttpResponse(
                json.dumps([{"id": id_, "updated_at": "2024-08-25"} for id_ in parent_ids]), 200
            ),
        )
        for ids in requested_ids:
            http_mocker.get(
                HttpRequest(
                    "https://api.example.com/children",
                    query_params={"ids": ids, "since": since},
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
def test_grouped_stream_with_the_migration_reads_from_the_oldest_cursor_and_keeps_one_cursor() -> (
    None
):
    # "a" was last read up to 2024-08-01, so every group starts there (minus the one-day lookback).
    records, final_state = _read_children(
        [{"type": "PerPartitionToGlobalStateMigration"}], _PER_PARTITION_STATE, since="2024-07-31"
    )

    assert sorted(record["id"] for record in records) == ["a-1", "b-1", "c-1"]
    assert final_state["use_global_cursor"] is True
    assert "states" not in final_state
    assert final_state["state"] == {"updated_at": "2024-09-01"}


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_global_substream_cursor_stream_with_the_migration_reads_from_the_oldest_cursor() -> None:
    records, final_state = _read_children(
        [{"type": "PerPartitionToGlobalStateMigration"}],
        _PER_PARTITION_STATE,
        since="2024-07-31",
        customize_stream=_with_global_substream_cursor,
        requested_ids=("a", "b", "c"),
    )

    assert sorted(record["id"] for record in records) == ["a-1", "b-1", "c-1"]
    assert final_state["use_global_cursor"] is True
    assert "states" not in final_state
    assert final_state["state"] == {"updated_at": "2024-09-01"}


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_incremental_dependency_keeps_the_saved_parent_state() -> None:
    # Only parent "c" changed since the saved parent state, so only its partition is read, from the oldest cursor.
    records, final_state = _read_children(
        [{"type": "PerPartitionToGlobalStateMigration"}],
        _PER_PARTITION_STATE,
        since="2024-07-31",
        customize_stream=_with_incremental_dependency,
        requested_ids=("c",),
        parents_query={"psince": "2024-08-19"},
        parent_ids=("c",),
    )

    assert [record["id"] for record in records] == ["c-1"]
    assert final_state["use_global_cursor"] is True
    assert "states" not in final_state


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_incremental_dependency_without_parent_state_reads_parents_from_the_migrated_cursor() -> (
    None
):
    stream_state = {
        key: value for key, value in _PER_PARTITION_STATE.items() if key != "parent_state"
    }

    records, final_state = _read_children(
        [{"type": "PerPartitionToGlobalStateMigration"}],
        stream_state,
        since="2024-07-31",
        customize_stream=_with_incremental_dependency,
        parents_query={"psince": "2024-08-01"},
    )

    assert sorted(record["id"] for record in records) == ["a-1", "b-1", "c-1"]
    assert final_state["use_global_cursor"] is True


def test_a_saved_offset_is_written_back_in_utc() -> None:
    # "12:00+0200" is 10:00 UTC, older than "11:00Z". Formatted without converting, it would become "12:00Z" and
    # skip the second partition's records between 11:00 and 12:00.
    converter = CustomFormatConcurrentStreamStateConverter(
        "%Y-%m-%dT%H:%M:%SZ", ["%Y-%m-%dT%H:%M:%S%z"]
    )
    migration = PerPartitionToGlobalStateMigration(
        cursor_field="updated_at",
        parse_cursor_value=converter.parse_timestamp,
        format_cursor_value=converter.output_format,
    )
    state = {
        "use_global_cursor": False,
        "states": [
            {"partition": {"id": "a"}, "cursor": {"updated_at": "2024-08-01T12:00:00+0200"}},
            {"partition": {"id": "b"}, "cursor": {"updated_at": "2024-08-01T11:00:00Z"}},
        ],
        "state": {"updated_at": "2024-08-02T00:00:00Z"},
    }

    assert migration.migrate(state)["state"] == {"updated_at": "2024-08-01T10:00:00Z"}


def _with_child_cursor_datetime_formats(stream: dict[str, Any]) -> None:
    _with_incremental_dependency(stream)
    stream["incremental_sync"]["cursor_datetime_formats"] = ["%Y-%m-%dT%H:%M:%SZ"]


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_a_parent_seeded_from_the_migrated_cursor_reads_it_in_its_own_format() -> None:
    # The oldest value is saved in a format only the child accepts. Written back in the child's datetime_format,
    # it seeds a parent that knows only "%Y-%m-%d".
    stream_state = {
        "use_global_cursor": False,
        "states": [
            {"partition": {"id": "a"}, "cursor": {"updated_at": "2024-08-01T00:00:00Z"}},
            {"partition": {"id": "b"}, "cursor": {"updated_at": "2024-08-18"}},
        ],
        "state": {"updated_at": "2024-08-20"},
        "lookback_window": 86400,
    }

    records, final_state = _read_children(
        [{"type": "PerPartitionToGlobalStateMigration"}],
        stream_state,
        since="2024-07-31",
        customize_stream=_with_child_cursor_datetime_formats,
        parents_query={"psince": "2024-08-01"},
    )

    assert sorted(record["id"] for record in records) == ["a-1", "b-1", "c-1"]
    assert final_state["use_global_cursor"] is True


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_grouped_stream_without_the_migration_keeps_per_partition_state() -> None:
    # Without the migration the saved `use_global_cursor: false` wins over the GroupingPartitionRouter.
    records, final_state = _read_children(None, _PER_PARTITION_STATE, since="2024-08-19")

    assert sorted(record["id"] for record in records) == ["a-1", "b-1", "c-1"]
    assert final_state["use_global_cursor"] is False
    assert "states" in final_state
