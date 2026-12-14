#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

"""
A stream whose manifest asks for a global cursor (GroupingPartitionRouter or `global_substream_cursor: true`) keeps a
global cursor even when its saved state is per-partition, e.g. because the manifest switched to a global cursor after
the state was written, or because the state was written by the legacy global cursor without a `use_global_cursor` flag.
"""

import copy
import json
from typing import Any, Callable, List, Mapping, Optional, Tuple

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
from airbyte_cdk.test.mock_http import HttpMocker, HttpRequest, HttpResponse

# Per-partition state written before the manifest asked for a global cursor. "a" was last read up to 2024-08-01; the
# global cursor (the newest record of the last completed sync) is 2024-08-20, with a one-day lookback window.
_PER_PARTITION_STATE = {
    "use_global_cursor": False,
    "states": [
        {"partition": {"id": "a", "parent_slice": {}}, "cursor": {"updated_at": "2024-08-01"}},
        {"partition": {"id": "b", "parent_slice": {}}, "cursor": {"updated_at": "2024-08-18"}},
    ],
    "state": {"updated_at": "2024-08-20"},
    "lookback_window": 86400,
}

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


def _child_stream() -> dict[str, Any]:
    return {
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


def _ungrouped(stream: dict[str, Any]) -> None:
    stream["retriever"]["partition_router"] = stream["retriever"]["partition_router"][
        "underlying_partition_router"
    ]
    stream["retriever"]["requester"]["request_parameters"] = {"ids": "{{ stream_partition['id'] }}"}


def _global_substream_cursor(stream: dict[str, Any]) -> None:
    _ungrouped(stream)
    stream["incremental_sync"]["global_substream_cursor"] = True


def _read_children(
    stream_state: Mapping[str, Any],
    requests: List[Tuple[str, str]],
    customize_stream: Optional[Callable[[dict[str, Any]], None]] = None,
) -> Tuple[List[Mapping[str, Any]], Mapping[str, Any]]:
    """Reads the children stream; `requests` are the (ids, since) pairs the read is expected to make."""
    stream = _child_stream()
    if customize_stream:
        customize_stream(stream)
    state = [
        AirbyteStateMessage(
            type=AirbyteStateType.STREAM,
            stream=AirbyteStreamState(
                stream_descriptor=StreamDescriptor(name="children", namespace=None),
                stream_state=AirbyteStateBlob(**copy.deepcopy(dict(stream_state))),
            ),
        )
    ]
    source = ConcurrentDeclarativeSource(
        source_config={
            "version": "6.0.0",
            "streams": [stream],
            "check": {"type": "CheckStream", "stream_names": ["children"]},
        },
        config={},
        catalog=_CATALOG,
        state=state,
    )

    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest("https://api.example.com/parents"),
            HttpResponse(json.dumps([{"id": id_} for id_ in ("a", "b", "c")]), 200),
        )
        for ids, since in requests:
            http_mocker.get(
                HttpRequest(
                    "https://api.example.com/children", query_params={"ids": ids, "since": since}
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
            source.read(logger=source.logger, config={}, catalog=_CATALOG, state=state)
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


@pytest.mark.parametrize(
    "customize_stream, requests",
    [
        pytest.param(
            None, [("a,b", "2024-08-19"), ("c", "2024-08-19")], id="grouping_partition_router"
        ),
        pytest.param(
            _global_substream_cursor,
            # Saved partitions that match the current ones resume from their own cursor on this sync.
            [("a", "2024-08-01"), ("b", "2024-08-18"), ("c", "2024-08-19")],
            id="global_substream_cursor",
        ),
    ],
)
@freezegun.freeze_time("2024-09-10T00:00:00")
def test_given_global_cursor_manifest_and_per_partition_state_when_read_then_resume_from_global_cursor(
    customize_stream: Optional[Callable[[dict[str, Any]], None]], requests: List[Tuple[str, str]]
) -> None:
    # Grouped partitions do not match the saved per-entity ones, so every group resumes from the global cursor minus
    # the lookback window: the global cursor only advances after a sync that read every partition.
    records, final_state = _read_children(_PER_PARTITION_STATE, requests, customize_stream)

    assert sorted(record["id"] for record in records) == ["a-1", "b-1", "c-1"]
    assert final_state["use_global_cursor"] is True
    assert "states" not in final_state
    assert final_state["state"] == {"updated_at": "2024-09-01"}


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_given_global_cursor_manifest_and_moved_state_when_next_read_then_state_stays_global() -> (
    None
):
    _, first_state = _read_children(
        _PER_PARTITION_STATE, [("a,b", "2024-08-19"), ("c", "2024-08-19")]
    )

    _, second_state = _read_children(first_state, [("a,b", "2024-09-01"), ("c", "2024-09-01")])

    assert second_state["use_global_cursor"] is True
    assert "states" not in second_state


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_given_global_cursor_manifest_and_legacy_global_state_without_flag_when_read_then_state_stays_global() -> (
    None
):
    # The legacy global cursor wrote `state` without `use_global_cursor`, which used to switch the stream to
    # per-partition state.
    legacy_state = {"state": {"updated_at": "2024-08-20"}, "lookback_window": 86400}

    _, final_state = _read_children(legacy_state, [("a,b", "2024-08-19"), ("c", "2024-08-19")])

    assert final_state["use_global_cursor"] is True
    assert "states" not in final_state


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_given_global_cursor_manifest_and_per_partition_state_without_global_cursor_when_read_then_read_from_start() -> (
    None
):
    # No sync has completed with data yet, so there is no safe resume point for every partition.
    state = {key: value for key, value in _PER_PARTITION_STATE.items() if key != "state"}

    _, final_state = _read_children(state, [("a,b", "2024-07-01"), ("c", "2024-07-01")])

    assert final_state["use_global_cursor"] is True
    assert final_state["state"] == {"updated_at": "2024-09-01"}


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_given_per_partition_manifest_and_per_partition_state_when_read_then_state_stays_per_partition() -> (
    None
):
    # Each saved partition resumes from its own cursor; a new partition from the global cursor minus the lookback.
    _, final_state = _read_children(
        _PER_PARTITION_STATE,
        [("a", "2024-08-01"), ("b", "2024-08-18"), ("c", "2024-08-19")],
        _ungrouped,
    )

    assert final_state["use_global_cursor"] is False
    assert len(final_state["states"]) == 3


@freezegun.freeze_time("2024-09-10T00:00:00")
def test_given_per_partition_manifest_and_saved_global_state_when_read_then_state_stays_global() -> (
    None
):
    # A saved `use_global_cursor: true` (e.g. after switching to global above the partition limit) still wins.
    state = {
        "use_global_cursor": True,
        "state": {"updated_at": "2024-08-20"},
        "lookback_window": 86400,
    }

    _, final_state = _read_children(
        state, [("a", "2024-08-19"), ("b", "2024-08-19"), ("c", "2024-08-19")], _ungrouped
    )

    assert final_state["use_global_cursor"] is True
    assert "states" not in final_state
