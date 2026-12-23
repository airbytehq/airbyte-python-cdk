# Copyright (c) 2025 Airbyte, Inc., all rights reserved.

"""
A parent stream sorted by update time lists a record again when the record changes during the sync. These tests cover how
`ConcurrentPerPartitionCursor` handles the repeated partition.
"""

import io
import json
import threading
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, List, Mapping, Optional, Tuple
from unittest.mock import Mock
from urllib.parse import parse_qs, urlparse

import pytest
import requests
import urllib3

from airbyte_cdk.models import SyncMode
from airbyte_cdk.sources.declarative.incremental.concurrent_partition_cursor import (
    ConcurrentCursorFactory,
    ConcurrentPerPartitionCursor,
)
from airbyte_cdk.sources.declarative.yaml_declarative_source import YamlDeclarativeSource
from airbyte_cdk.sources.streams.concurrent.cursor import ConcurrentCursor, CursorField
from airbyte_cdk.sources.streams.concurrent.state_converters.datetime_stream_state_converter import (
    CustomFormatConcurrentStreamStateConverter,
)
from airbyte_cdk.sources.types import StreamSlice
from airbyte_cdk.test.catalog_builder import CatalogBuilder
from airbyte_cdk.test.entrypoint_wrapper import read
from airbyte_cdk.test.state_builder import StateBuilder

_DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
# Parent records in the order the API lists them, each with the parent state once the record was read
_REPEATED_PARENT = [("1", "A"), ("2", "B"), ("1", "C"), ("3", "D"), ("4", "E")]


class _ParentRouter:
    def __init__(self, rows: List[Tuple[str, str]]) -> None:
        self._rows = rows
        self._state: Mapping[str, Any] = {}

    def stream_slices(self) -> Iterable[StreamSlice]:
        for key, parent_state in self._rows:
            yield StreamSlice(partition={"id": key}, cursor_slice={})
            self._state = {"issues": {"updated": parent_state}}

    def get_stream_state(self) -> Mapping[str, Any]:
        return self._state


def _cursor(
    rows: List[Tuple[str, str]],
    use_global_cursor: bool = True,
    slice_range: Optional[timedelta] = None,
) -> ConcurrentPerPartitionCursor:
    converter = CustomFormatConcurrentStreamStateConverter(
        _DATETIME_FORMAT, [_DATETIME_FORMAT], is_sequential_state=True
    )
    cursor_field = CursorField("updated")
    state_manager = Mock()

    def create_cursor(
        stream_state: Mapping[str, Any], runtime_lookback_window: Optional[timedelta]
    ) -> ConcurrentCursor:
        return ConcurrentCursor(
            stream_name="changes",
            stream_namespace=None,
            stream_state=stream_state,
            message_repository=Mock(),
            connector_state_manager=state_manager,
            connector_state_converter=converter,
            cursor_field=cursor_field,
            slice_boundary_fields=None,
            start=datetime(2025, 1, 1, tzinfo=timezone.utc),
            end_provider=lambda: datetime(2025, 1, 21, tzinfo=timezone.utc),
            slice_range=slice_range,
        )

    return ConcurrentPerPartitionCursor(
        cursor_factory=ConcurrentCursorFactory(create_cursor),
        partition_router=_ParentRouter(rows),  # type: ignore[arg-type]
        stream_name="changes",
        stream_namespace=None,
        stream_state={},
        message_repository=Mock(),
        connector_state_manager=state_manager,
        connector_state_converter=converter,
        cursor_field=cursor_field,
        use_global_cursor=use_global_cursor,
    )


def _start_each_read(cursor: ConcurrentPerPartitionCursor) -> List[StreamSlice]:
    slices = []
    for stream_slice in cursor.stream_slices():
        cursor.on_partition_read_start(stream_slice)
        slices.append(stream_slice)
    return slices


def _close(cursor: ConcurrentPerPartitionCursor, stream_slice: StreamSlice) -> None:
    cursor.close_partition(Mock(to_slice=Mock(return_value=stream_slice)))


def _ids(slices: Iterable[StreamSlice]) -> List[str]:
    return [stream_slice.partition["id"] for stream_slice in slices]


def _assert_nothing_is_tracked(cursor: ConcurrentPerPartitionCursor) -> None:
    assert not cursor._semaphore_per_partition
    assert not cursor._processing_partitions_indexes
    assert not cursor._partition_key_to_index
    assert not cursor._partitions_done_generating_stream_slices
    assert not cursor._partitions_with_queued_read
    assert not cursor._partition_parent_state_map


def test_repeat_is_skipped_while_the_first_read_is_queued():
    cursor = _cursor(_REPEATED_PARENT)

    slices = list(cursor.stream_slices())

    assert _ids(slices) == ["1", "2", "3", "4"]
    for stream_slice in slices:
        _close(cursor, stream_slice)
    _assert_nothing_is_tracked(cursor)


@pytest.mark.parametrize("use_global_cursor", [True, False], ids=["global", "per_partition"])
@pytest.mark.parametrize(
    "first_to_close, last_to_close",
    [(0, 2), (2, 0)],
    ids=["first_read_closes_first", "second_read_closes_first"],
)
def test_repeat_is_read_again_and_holds_the_parent_state(
    use_global_cursor, first_to_close, last_to_close
):
    cursor = _cursor(_REPEATED_PARENT, use_global_cursor)
    slices = _start_each_read(cursor)
    assert _ids(slices) == ["1", "2", "1", "3", "4"]

    for index in (1, 3, 4, first_to_close):
        _close(cursor, slices[index])
        cursor.ensure_at_least_one_state_emitted()
        assert not cursor.state.get("parent_state")

    _close(cursor, slices[last_to_close])
    cursor.ensure_at_least_one_state_emitted()
    assert cursor.state["parent_state"] == {"issues": {"updated": "E"}}
    _assert_nothing_is_tracked(cursor)


def test_repeat_is_read_again_when_only_one_slice_of_the_first_read_started():
    cursor = _cursor([("1", "A"), ("1", "B")], slice_range=timedelta(days=10))
    generator = cursor.stream_slices()

    cursor.on_partition_read_start(next(generator))

    assert _ids(generator) == ["1", "1", "1"]


def test_partition_stays_open_until_the_second_read_has_generated_all_its_slices():
    cursor = _cursor([("1", "A"), ("1", "B"), ("2", "C")], slice_range=timedelta(days=10))
    generator = cursor.stream_slices()
    generated = []
    for _ in range(3):  # two slices of the first read and one slice of the second read
        generated.append(next(generator))
        cursor.on_partition_read_start(generated[-1])
    for stream_slice in generated:
        _close(cursor, stream_slice)
    assert cursor._processing_partitions_indexes == [0, 1]

    remaining = list(generator)
    assert _ids(remaining) == ["1", "2", "2"]
    for stream_slice in remaining:
        _close(cursor, stream_slice)
    _assert_nothing_is_tracked(cursor)


def test_parent_state_during_the_sync_is_the_newest_one_without_open_reads():
    cursor = _cursor(_REPEATED_PARENT)
    slices = _start_each_read(cursor)

    for index in (1, 2, 0):  # the reads of "3" and "4" stay open
        _close(cursor, slices[index])

    # "B" is the state when the repeat was generated. The older state "A" must not replace it.
    assert cursor.state["parent_state"] == {"issues": {"updated": "B"}}


class _FakeApi:
    """
    `/issues` returns the issues updated since the parent state, sorted by update time, with no upper bound.
    `/changes` returns the changes of one issue. Issue 1 and then issue 2 change during the first sync, right after the API
    built the response for the changes of issue 1.
    """

    _PAGE_SIZE = 2
    _TIMEOUT_IN_SECONDS = 20

    def __init__(self, first_read_stays_open: bool) -> None:
        self._first_read_stays_open = first_read_stays_open
        self._lock = threading.Lock()
        self._updated = {issue: issue for issue in range(1, 9)}
        self._changes = {issue: [f"{issue}-old"] for issue in range(1, 9)}
        self._changed = threading.Event()
        self._changed_issues_listed = threading.Event()

    @staticmethod
    def timestamp(minute: int) -> str:
        return (datetime(2025, 1, 1) + timedelta(minutes=minute)).strftime(_DATETIME_FORMAT)

    def send(
        self, adapter: requests.adapters.HTTPAdapter, request: requests.PreparedRequest, **_: Any
    ) -> requests.Response:
        url = urlparse(str(request.url))
        query = {key: values[0] for key, values in parse_qs(url.query).items()}
        body = self._issues(query) if url.path == "/issues" else self._issue_changes(query)
        response = urllib3.HTTPResponse(
            body=io.BytesIO(json.dumps(body).encode()),
            status=200,
            headers={"Content-Type": "application/json"},
            preload_content=False,
            request_url=request.url,
        )
        return adapter.build_response(request, response)

    def _issues(self, query: Mapping[str, str]) -> Mapping[str, Any]:
        after = tuple(int(part) for part in query.get("after", "0-0").split("-"))
        if after == (6, 6):  # the last page of the original issues comes after the changes
            assert self._changed.wait(self._TIMEOUT_IN_SECONDS)
        with self._lock:
            rows = sorted(
                (updated, issue)
                for issue, updated in self._updated.items()
                if self.timestamp(updated) >= query["since"] and (updated, issue) > after
            )
        page = rows[: self._PAGE_SIZE]
        body: dict[str, Any] = {
            "items": [{"id": issue, "updated": self.timestamp(updated)} for updated, issue in page]
        }
        if len(rows) > self._PAGE_SIZE:
            body["next"] = "-".join(str(part) for part in page[-1])
        elif self._changed.is_set():
            self._changed_issues_listed.set()
        return body

    def _issue_changes(self, query: Mapping[str, str]) -> Mapping[str, Any]:
        issue = int(query["issue"])
        with self._lock:
            created = self.timestamp(self._updated[issue])
            body = {"items": [{"id": id_, "created": created} for id_ in self._changes[issue]]}
            is_first_read = issue == 1 and not self._changed.is_set()
            if is_first_read:
                for changed_issue, minute in ((1, 100), (2, 101)):
                    self._updated[changed_issue] = minute
                    self._changes[changed_issue].append(f"{changed_issue}-new")
                self._changed.set()
        if is_first_read and self._first_read_stays_open:
            assert self._changed_issues_listed.wait(self._TIMEOUT_IN_SECONDS)
            threading.Event().wait(0.5)  # let the CDK process the page that lists issue 1 again
        return body


def _manifest() -> Mapping[str, Any]:
    # The cache of parent requests is shared in the process. A new host for each sync acts like a new process.
    url_base = f"https://{uuid.uuid4().hex}.test"

    def stream(
        name: str,
        cursor_field: str,
        request_parameters: Mapping[str, str],
        **retriever: Any,
    ) -> Mapping[str, Any]:
        return {
            "type": "DeclarativeStream",
            "name": name,
            "primary_key": ["id"],
            "incremental_sync": {
                "type": "DatetimeBasedCursor",
                "cursor_field": cursor_field,
                "datetime_format": _DATETIME_FORMAT,
                "start_datetime": "2025-01-01T00:00:00Z",
            },
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {
                    "type": "HttpRequester",
                    "url": f"{url_base}/{name}",
                    "request_parameters": request_parameters,
                },
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "DpathExtractor", "field_path": ["items"]},
                },
                **retriever,
            },
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {"type": "object", "properties": {}},
            },
        }

    issues = stream(
        "issues",
        "updated",
        {"since": "{{ stream_interval.start_time }}"},
        paginator={
            "type": "DefaultPaginator",
            "page_token_option": {
                "type": "RequestOption",
                "inject_into": "request_parameter",
                "field_name": "after",
            },
            "pagination_strategy": {
                "type": "CursorPagination",
                "cursor_value": "{{ response.next }}",
                "stop_condition": "{{ not response.next }}",
            },
        },
    )
    changes = stream(
        "changes",
        "created",
        {"issue": "{{ stream_partition.issue_id }}"},
        partition_router={
            "type": "SubstreamPartitionRouter",
            "parent_stream_configs": [
                {
                    "type": "ParentStreamConfig",
                    "parent_key": "id",
                    "partition_field": "issue_id",
                    "incremental_dependency": True,
                    "stream": issues,
                }
            ],
        },
    )
    return {
        "version": "6.0.0",
        "type": "DeclarativeSource",
        "check": {"type": "CheckStream", "stream_names": ["changes"]},
        "streams": [changes],
        "spec": {
            "type": "Spec",
            "connection_specification": {"type": "object", "properties": {}},
        },
        "concurrency_level": {"type": "ConcurrencyLevel", "default_concurrency": 4},
    }


@pytest.mark.parametrize(
    "first_read_stays_open", [True, False], ids=["first_read_open", "first_read_closed"]
)
def test_change_of_a_parent_record_during_the_sync_is_not_lost(
    first_read_stays_open, tmp_path, monkeypatch
):
    api = _FakeApi(first_read_stays_open)
    monkeypatch.setattr(
        requests.adapters.HTTPAdapter,
        "send",
        lambda adapter, request, **kwargs: api.send(adapter, request, **kwargs),
    )
    catalog = CatalogBuilder().with_stream("changes", SyncMode.incremental).build()
    manifest_path = tmp_path / "manifest.yaml"
    state = StateBuilder().build()
    ids = set()

    for _ in range(2):
        manifest_path.write_text(json.dumps(_manifest()))
        source = YamlDeclarativeSource(
            path_to_yaml=str(manifest_path), catalog=catalog, config={}, state=state
        )
        output = read(source, {}, catalog, state)
        assert not output.errors
        ids.update(record.record.data["id"] for record in output.records)
        stream_state = output.most_recent_state.stream_state.__dict__
        assert stream_state["parent_state"] == {"issues": {"updated": api.timestamp(101)}}
        state = StateBuilder().with_stream_state("changes", stream_state).build()

    assert {"1-new", "2-new"} <= ids
