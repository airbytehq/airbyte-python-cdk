#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#

import copy
import dataclasses
import json
import logging
import os
from typing import List, Literal
from unittest import mock
from unittest.mock import MagicMock, patch

import meteorjson as orjson
import pytest
import requests

from airbyte_cdk import connector_builder
from airbyte_cdk.connector_builder.connector_builder_handler import (
    create_source,
    get_limits,
    resolve_manifest,
)
from airbyte_cdk.connector_builder.main import (
    handle_connector_builder_request,
    handle_request,
    read_stream,
)
from airbyte_cdk.connector_builder.models import (
    LogMessage,
    StreamRead,
    StreamReadPages,
    StreamReadSlices,
)
from airbyte_cdk.models import (
    AirbyteLogMessage,
    AirbyteMessage,
    AirbyteMessageSerializer,
    AirbyteRecordMessage,
    AirbyteStateBlob,
    AirbyteStateMessage,
    AirbyteStream,
    AirbyteStreamState,
    ConfiguredAirbyteCatalog,
    ConfiguredAirbyteCatalogSerializer,
    ConfiguredAirbyteStream,
    ConnectorSpecification,
    DestinationSyncMode,
    Level,
    StreamDescriptor,
    SyncMode,
    Type,
)
from airbyte_cdk.models import Type as MessageType
from airbyte_cdk.sources.declarative.concurrent_declarative_source import (
    ConcurrentDeclarativeSource,
    TestLimits,
)
from airbyte_cdk.sources.declarative.parsers.custom_code_compiler import (
    ENV_VAR_ALLOW_CUSTOM_CODE,
    AirbyteCustomCodeNotPermittedError,
)
from airbyte_cdk.sources.declarative.retrievers.simple_retriever import SimpleRetriever
from airbyte_cdk.sources.declarative.stream_slicers import StreamSlicerTestReadDecorator
from airbyte_cdk.sources.streams.concurrent.default_stream import DefaultStream
from airbyte_cdk.test.mock_http import HttpMocker, HttpRequest, HttpResponse
from airbyte_cdk.utils.airbyte_secrets_utils import filter_secrets, update_secrets
from unit_tests.connector_builder.utils import create_configured_catalog

_stream_name = "stream_with_custom_requester"
_stream_primary_key = "id"
_stream_url_base = "https://api.sendgrid.com"
_stream_options = {
    "name": _stream_name,
    "primary_key": _stream_primary_key,
    "url_base": _stream_url_base,
}
_page_size = 2

_A_STATE = [
    AirbyteStateMessage(
        type="STREAM",
        stream=AirbyteStreamState(
            stream_descriptor=StreamDescriptor(name=_stream_name),
            stream_state=AirbyteStateBlob({"key": "value"}),
        ),
    )
]

_A_PER_PARTITION_STATE = [
    AirbyteStateMessage(
        type="STREAM",
        stream=AirbyteStreamState(
            stream_descriptor=StreamDescriptor(name=_stream_name),
            stream_state=AirbyteStateBlob(
                {
                    "states": [
                        {
                            "partition": {"key": "value"},
                            "cursor": {"item_id": 0},
                        },
                    ],
                    "parent_state": {},
                }
            ),
        ),
    )
]

MANIFEST = {
    "version": "0.30.3",
    "definitions": {
        "retriever": {
            "paginator": {
                "type": "DefaultPaginator",
                "page_size": _page_size,
                "page_size_option": {"inject_into": "request_parameter", "field_name": "page_size"},
                "page_token_option": {"inject_into": "path", "type": "RequestPath"},
                "pagination_strategy": {
                    "type": "CursorPagination",
                    "cursor_value": "{{ response._metadata.next }}",
                    "page_size": _page_size,
                },
            },
            "partition_router": {
                "type": "ListPartitionRouter",
                "values": ["0", "1", "2", "3", "4", "5", "6", "7"],
                "cursor_field": "item_id",
            },
            "requester": {
                "path": "/v3/marketing/lists",
                "authenticator": {
                    "type": "BearerAuthenticator",
                    "api_token": "{{ config.apikey }}",
                },
                "request_parameters": {"a_param": "10"},
            },
            "record_selector": {"extractor": {"field_path": ["result"]}},
        },
    },
    "streams": [
        {
            "type": "DeclarativeStream",
            "$parameters": _stream_options,
            "retriever": "#/definitions/retriever",
        },
    ],
    "check": {"type": "CheckStream", "stream_names": ["lists"]},
    "spec": {
        "connection_specification": {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "required": [],
            "properties": {},
            "additionalProperties": True,
        },
        "type": "Spec",
    },
}

DYNAMIC_STREAM_MANIFEST = {
    "version": "0.30.3",
    "definitions": {
        "retriever": {
            "paginator": {
                "type": "DefaultPaginator",
                "page_size": _page_size,
                "page_size_option": {"inject_into": "request_parameter", "field_name": "page_size"},
                "page_token_option": {"inject_into": "path", "type": "RequestPath"},
                "pagination_strategy": {
                    "type": "CursorPagination",
                    "cursor_value": "{{ response._metadata.next }}",
                    "page_size": _page_size,
                },
            },
            "partition_router": {
                "type": "ListPartitionRouter",
                "values": ["0", "1", "2", "3", "4", "5", "6", "7"],
                "cursor_field": "item_id",
            },
            "requester": {
                "path": "/v3/marketing/lists",
                "authenticator": {
                    "type": "BearerAuthenticator",
                    "api_token": "{{ config.apikey }}",
                },
                "request_parameters": {"a_param": "10"},
            },
            "record_selector": {"extractor": {"field_path": ["result"]}},
        },
    },
    "streams": [
        {
            "type": "DeclarativeStream",
            "$parameters": _stream_options,
            "retriever": "#/definitions/retriever",
        },
    ],
    "check": {"type": "CheckStream", "stream_names": ["lists"]},
    "spec": {
        "connection_specification": {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "required": [],
            "properties": {},
            "additionalProperties": True,
        },
        "type": "Spec",
    },
    "dynamic_streams": [
        {
            "type": "DynamicDeclarativeStream",
            "name": "TestDynamicStream",
            "stream_template": {
                "type": "DeclarativeStream",
                "name": "",
                "primary_key": [],
                "schema_loader": {
                    "type": "InlineSchemaLoader",
                    "schema": {
                        "$schema": "http://json-schema.org/schema#",
                        "properties": {
                            "ABC": {"type": "number"},
                            "AED": {"type": "number"},
                        },
                        "type": "object",
                    },
                },
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {
                        "type": "HttpRequester",
                        "url_base": "https://api.test.com",
                        "path": "",
                        "http_method": "GET",
                        "authenticator": {
                            "type": "ApiKeyAuthenticator",
                            "header": "apikey",
                            "api_token": "{{ config['api_key'] }}",
                        },
                    },
                    "record_selector": {
                        "type": "RecordSelector",
                        "extractor": {"type": "DpathExtractor", "field_path": []},
                    },
                    "paginator": {"type": "NoPagination"},
                },
            },
            "components_resolver": {
                "type": "HttpComponentsResolver",
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {
                        "type": "HttpRequester",
                        "url_base": "https://api.test.com",
                        "path": "parent/{{ stream_partition.parent_id }}/items",
                        "http_method": "GET",
                        "authenticator": {
                            "type": "ApiKeyAuthenticator",
                            "header": "apikey",
                            "api_token": "{{ config['api_key'] }}",
                        },
                    },
                    "record_selector": {
                        "type": "RecordSelector",
                        "extractor": {"type": "DpathExtractor", "field_path": []},
                    },
                    "paginator": {"type": "NoPagination"},
                    "partition_router": {
                        "type": "SubstreamPartitionRouter",
                        "parent_stream_configs": [
                            {
                                "type": "ParentStreamConfig",
                                "parent_key": "id",
                                "partition_field": "parent_id",
                                "stream": {
                                    "type": "DeclarativeStream",
                                    "name": "parent",
                                    "retriever": {
                                        "type": "SimpleRetriever",
                                        "requester": {
                                            "type": "HttpRequester",
                                            "url_base": "https://api.test.com",
                                            "path": "/parents",
                                            "http_method": "GET",
                                            "authenticator": {
                                                "type": "ApiKeyAuthenticator",
                                                "header": "apikey",
                                                "api_token": "{{ config['api_key'] }}",
                                            },
                                        },
                                        "record_selector": {
                                            "type": "RecordSelector",
                                            "extractor": {
                                                "type": "DpathExtractor",
                                                "field_path": [],
                                            },
                                        },
                                    },
                                    "schema_loader": {
                                        "type": "InlineSchemaLoader",
                                        "schema": {
                                            "$schema": "http://json-schema.org/schema#",
                                            "properties": {"id": {"type": "integer"}},
                                            "type": "object",
                                        },
                                    },
                                },
                            }
                        ],
                    },
                },
                "components_mapping": [
                    {
                        "type": "ComponentMappingDefinition",
                        "field_path": ["name"],
                        "value": "parent_{{stream_slice['parent_id']}}_{{components_values['name']}}",
                    },
                    {
                        "type": "ComponentMappingDefinition",
                        "field_path": [
                            "retriever",
                            "requester",
                            "path",
                        ],
                        "value": "{{ stream_slice['parent_id'] }}/{{ components_values['id'] }}",
                    },
                ],
            },
        }
    ],
}

OAUTH_MANIFEST = {
    "version": "0.30.3",
    "definitions": {
        "retriever": {
            "paginator": {
                "type": "DefaultPaginator",
                "page_size": _page_size,
                "page_size_option": {"inject_into": "request_parameter", "field_name": "page_size"},
                "page_token_option": {"inject_into": "path", "type": "RequestPath"},
                "pagination_strategy": {
                    "type": "CursorPagination",
                    "cursor_value": "{{ response.next }}",
                    "page_size": _page_size,
                },
            },
            "partition_router": {
                "type": "ListPartitionRouter",
                "values": ["0", "1", "2", "3", "4", "5", "6", "7"],
                "cursor_field": "item_id",
            },
            "requester": {
                "path": "/v3/marketing/lists",
                "authenticator": {"type": "OAuthAuthenticator", "api_token": "{{ config.apikey }}"},
                "request_parameters": {"a_param": "10"},
            },
            "record_selector": {"extractor": {"field_path": ["result"]}},
        },
    },
    "streams": [
        {
            "type": "DeclarativeStream",
            "$parameters": _stream_options,
            "retriever": "#/definitions/retriever",
        },
    ],
    "check": {"type": "CheckStream", "stream_names": ["lists"]},
    "spec": {
        "connection_specification": {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "required": [],
            "properties": {},
            "additionalProperties": True,
        },
        "type": "Spec",
    },
}

RESOLVE_MANIFEST_CONFIG = {
    "__injected_declarative_manifest": MANIFEST,
    "__command": "resolve_manifest",
}

RESOLVE_DYNAMIC_STREAM_MANIFEST_CONFIG = {
    "__injected_declarative_manifest": DYNAMIC_STREAM_MANIFEST,
    "__command": "full_resolve_manifest",
    "__test_read_config": {"max_streams": 2},
}

TEST_READ_CONFIG = {
    "__injected_declarative_manifest": MANIFEST,
    "__command": "test_read",
    "__test_read_config": {"max_pages_per_slice": 2, "max_slices": 5, "max_records": 10},
}

DUMMY_CATALOG = {
    "streams": [
        {
            "stream": {
                "name": "dummy_stream",
                "json_schema": {
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "type": "object",
                    "properties": {},
                },
                "supported_sync_modes": ["full_refresh"],
                "source_defined_cursor": False,
            },
            "sync_mode": "full_refresh",
            "destination_sync_mode": "overwrite",
        }
    ]
}

CONFIGURED_CATALOG = {
    "streams": [
        {
            "stream": {
                "name": _stream_name,
                "json_schema": {
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "type": "object",
                    "properties": {},
                },
                "supported_sync_modes": ["full_refresh"],
                "source_defined_cursor": False,
            },
            "sync_mode": "full_refresh",
            "destination_sync_mode": "overwrite",
        }
    ]
}

MOCK_RESPONSE = {
    "result": [
        {"id": 1, "name": "Nora Moon", "position": "director"},
        {"id": 2, "name": "Hae Sung Jung", "position": "cinematographer"},
        {"id": 3, "name": "Arthur Zenneranski", "position": "composer"},
    ]
}


def get_retriever(stream: DefaultStream):
    return stream._stream_partition_generator._partition_factory._retriever


@pytest.fixture
def valid_resolve_manifest_config_file(tmp_path):
    config_file = tmp_path / "config.json"
    config_file.write_text(json.dumps(RESOLVE_MANIFEST_CONFIG))
    return config_file


@pytest.fixture
def valid_read_config_file(tmp_path):
    config_file = tmp_path / "config.json"
    config_file.write_text(json.dumps(TEST_READ_CONFIG))
    return config_file


@pytest.fixture
def dummy_catalog(tmp_path):
    config_file = tmp_path / "catalog.json"
    config_file.write_text(json.dumps(DUMMY_CATALOG))
    return config_file


@pytest.fixture
def configured_catalog(tmp_path):
    config_file = tmp_path / "catalog.json"
    config_file.write_text(json.dumps(CONFIGURED_CATALOG))
    return config_file


@pytest.fixture
def invalid_config_file(tmp_path):
    invalid_config = copy.deepcopy(RESOLVE_MANIFEST_CONFIG)
    invalid_config["__command"] = "bad_command"
    config_file = tmp_path / "config.json"
    config_file.write_text(json.dumps(invalid_config))
    return config_file


def _mocked_send(self, request, **kwargs) -> requests.Response:
    """
    Mocks the outbound send operation to provide faster and more reliable responses compared to actual API requests
    """
    response = requests.Response()
    response.request = request
    response.status_code = 200
    response.headers = {"header": "value"}
    response_body = MOCK_RESPONSE
    response._content = json.dumps(response_body).encode("utf-8")
    return response


def test_handle_resolve_manifest(valid_resolve_manifest_config_file, dummy_catalog):
    with mock.patch.object(
        connector_builder.main,
        "handle_connector_builder_request",
        return_value=AirbyteMessage(type=MessageType.RECORD),
    ) as patched_handle:
        handle_request(
            [
                "read",
                "--config",
                str(valid_resolve_manifest_config_file),
                "--catalog",
                str(dummy_catalog),
            ],
        )
        assert patched_handle.call_count == 1


def test_handle_test_read(valid_read_config_file, configured_catalog):
    with mock.patch.object(
        connector_builder.main,
        "handle_connector_builder_request",
        return_value=AirbyteMessage(type=MessageType.RECORD),
    ) as patch:
        handle_request(
            [
                "read",
                "--config",
                str(valid_read_config_file),
                "--catalog",
                str(configured_catalog),
            ],
        )
        assert patch.call_count == 1


def test_resolve_manifest(valid_resolve_manifest_config_file):
    config = copy.deepcopy(RESOLVE_MANIFEST_CONFIG)
    command = "resolve_manifest"
    config["__command"] = command
    source = ConcurrentDeclarativeSource(
        catalog=None, config=config, state=None, source_config=MANIFEST
    )
    limits = TestLimits()
    resolved_manifest = handle_connector_builder_request(
        source, command, config, create_configured_catalog("dummy_stream"), _A_STATE, limits
    )

    expected_resolved_manifest = {
        "type": "DeclarativeSource",
        "version": "0.30.3",
        "definitions": {
            "retriever": {
                "paginator": {
                    "type": "DefaultPaginator",
                    "page_size": _page_size,
                    "page_size_option": {
                        "inject_into": "request_parameter",
                        "field_name": "page_size",
                    },
                    "page_token_option": {"inject_into": "path", "type": "RequestPath"},
                    "pagination_strategy": {
                        "type": "CursorPagination",
                        "cursor_value": "{{ response._metadata.next }}",
                        "page_size": _page_size,
                    },
                },
                "partition_router": {
                    "type": "ListPartitionRouter",
                    "values": ["0", "1", "2", "3", "4", "5", "6", "7"],
                    "cursor_field": "item_id",
                },
                "requester": {
                    "path": "/v3/marketing/lists",
                    "authenticator": {
                        "type": "BearerAuthenticator",
                        "api_token": "{{ config.apikey }}",
                    },
                    "request_parameters": {"a_param": "10"},
                },
                "record_selector": {"extractor": {"field_path": ["result"]}},
            },
        },
        "streams": [
            {
                "type": "DeclarativeStream",
                "retriever": {
                    "type": "SimpleRetriever",
                    "paginator": {
                        "type": "DefaultPaginator",
                        "page_size": _page_size,
                        "page_size_option": {
                            "type": "RequestOption",
                            "inject_into": "request_parameter",
                            "field_name": "page_size",
                            "name": _stream_name,
                            "primary_key": _stream_primary_key,
                            "url_base": _stream_url_base,
                            "$parameters": _stream_options,
                        },
                        "page_token_option": {
                            "type": "RequestPath",
                            "inject_into": "path",
                            "name": _stream_name,
                            "primary_key": _stream_primary_key,
                            "url_base": _stream_url_base,
                            "$parameters": _stream_options,
                        },
                        "pagination_strategy": {
                            "type": "CursorPagination",
                            "cursor_value": "{{ response._metadata.next }}",
                            "name": _stream_name,
                            "primary_key": _stream_primary_key,
                            "url_base": _stream_url_base,
                            "$parameters": _stream_options,
                            "page_size": _page_size,
                        },
                        "name": _stream_name,
                        "primary_key": _stream_primary_key,
                        "url_base": _stream_url_base,
                        "$parameters": _stream_options,
                    },
                    "requester": {
                        "type": "HttpRequester",
                        "path": "/v3/marketing/lists",
                        "authenticator": {
                            "type": "BearerAuthenticator",
                            "api_token": "{{ config.apikey }}",
                            "name": _stream_name,
                            "primary_key": _stream_primary_key,
                            "url_base": _stream_url_base,
                            "$parameters": _stream_options,
                        },
                        "request_parameters": {"a_param": "10"},
                        "name": _stream_name,
                        "primary_key": _stream_primary_key,
                        "url_base": _stream_url_base,
                        "$parameters": _stream_options,
                    },
                    "partition_router": {
                        "type": "ListPartitionRouter",
                        "values": ["0", "1", "2", "3", "4", "5", "6", "7"],
                        "cursor_field": "item_id",
                        "name": _stream_name,
                        "primary_key": _stream_primary_key,
                        "url_base": _stream_url_base,
                        "$parameters": _stream_options,
                    },
                    "record_selector": {
                        "type": "RecordSelector",
                        "extractor": {
                            "type": "DpathExtractor",
                            "field_path": ["result"],
                            "name": _stream_name,
                            "primary_key": _stream_primary_key,
                            "url_base": _stream_url_base,
                            "$parameters": _stream_options,
                        },
                        "name": _stream_name,
                        "primary_key": _stream_primary_key,
                        "url_base": _stream_url_base,
                        "$parameters": _stream_options,
                    },
                    "name": _stream_name,
                    "primary_key": _stream_primary_key,
                    "url_base": _stream_url_base,
                    "$parameters": _stream_options,
                },
                "name": _stream_name,
                "primary_key": _stream_primary_key,
                "url_base": _stream_url_base,
                "$parameters": _stream_options,
            },
        ],
        "check": {"type": "CheckStream", "stream_names": ["lists"]},
        "spec": {
            "connection_specification": {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "type": "object",
                "required": [],
                "properties": {},
                "additionalProperties": True,
            },
            "type": "Spec",
        },
    }
    assert resolved_manifest.record.data["manifest"] == expected_resolved_manifest
    assert resolved_manifest.record.stream == "resolve_manifest"


def test_resolve_manifest_error_returns_error_response():
    class MockConcurrentDeclarativeSource:
        @property
        def resolved_manifest(self):
            raise ValueError

    source = MockConcurrentDeclarativeSource()
    response = resolve_manifest(source)
    assert "Error resolving manifest" in response.trace.error.message


def test_read():
    config = TEST_READ_CONFIG
    source = ConcurrentDeclarativeSource(
        catalog=None, config=config, state=None, source_config=MANIFEST
    )

    real_record = AirbyteRecordMessage(
        data={"id": "1234", "key": "value"}, emitted_at=1, stream=_stream_name
    )
    stream_read = StreamRead(
        logs=[{"message": "here be a log message"}],
        slices=[
            StreamReadSlices(
                pages=[StreamReadPages(records=[real_record], request=None, response=None)],
                slice_descriptor=None,
                state=None,
            )
        ],
        auxiliary_requests=[],
        test_read_limit_reached=False,
        inferred_schema=None,
        inferred_datetime_formats=None,
        latest_config_update={},
    )

    expected_airbyte_message = AirbyteMessage(
        type=MessageType.RECORD,
        record=AirbyteRecordMessage(
            stream=_stream_name,
            data={
                "logs": [{"message": "here be a log message"}],
                "slices": [
                    {
                        "pages": [{"records": [real_record], "request": None, "response": None}],
                        "slice_descriptor": None,
                        "state": None,
                        "auxiliary_requests": None,
                    }
                ],
                "test_read_limit_reached": False,
                "auxiliary_requests": [],
                "inferred_schema": None,
                "inferred_datetime_formats": None,
                "latest_config_update": {},
            },
            emitted_at=1,
        ),
    )
    limits = TestLimits()
    with patch(
        "airbyte_cdk.connector_builder.test_reader.TestReader.run_test_read",
        return_value=stream_read,
    ) as mock:
        output_record = handle_connector_builder_request(
            source,
            "test_read",
            config,
            ConfiguredAirbyteCatalogSerializer.load(CONFIGURED_CATALOG),
            _A_STATE,
            limits,
        )
        mock.assert_called_with(
            source,
            config,
            ConfiguredAirbyteCatalogSerializer.load(CONFIGURED_CATALOG),
            _stream_name,
            _A_STATE,
            limits.max_records,
        )
        output_record.record.emitted_at = 1
        assert (
            orjson.dumps(AirbyteMessageSerializer.dump(output_record)).decode()
            == orjson.dumps(AirbyteMessageSerializer.dump(expected_airbyte_message)).decode()
        )


def test_config_update() -> None:
    manifest = copy.deepcopy(MANIFEST)
    manifest["definitions"]["retriever"]["requester"]["authenticator"] = {
        "type": "OAuthAuthenticator",
        "token_refresh_endpoint": "https://oauth.endpoint.com/tokens/bearer",
        "client_id": "{{ config['credentials']['client_id'] }}",
        "client_secret": "{{ config['credentials']['client_secret'] }}",
        "refresh_token": "{{ config['credentials']['refresh_token'] }}",
        "refresh_token_updater": {},
    }
    config = copy.deepcopy(TEST_READ_CONFIG)
    config["__injected_declarative_manifest"] = manifest
    config["credentials"] = {
        "client_id": "a client id",
        "client_secret": "a client secret",
        "refresh_token": "a refresh token",
    }
    source = ConcurrentDeclarativeSource(
        catalog=None,
        config=config,
        state=None,
        source_config=manifest,
        emit_connector_builder_messages=True,
    )

    refresh_request_response = {
        "access_token": "an updated access token",
        "refresh_token": "an updated refresh token",
        "expires_in": 3600,
    }
    with patch(
        "airbyte_cdk.sources.streams.http.requests_native_auth.SingleUseRefreshTokenOauth2Authenticator._make_handled_request",
        return_value=refresh_request_response,
    ):
        output = handle_connector_builder_request(
            source,
            "test_read",
            config,
            ConfiguredAirbyteCatalogSerializer.load(CONFIGURED_CATALOG),
            _A_PER_PARTITION_STATE,
            TestLimits(),
        )
        assert output.record.data["latest_config_update"]


@pytest.mark.parametrize(
    "refresh_token_name, single_use, nested",
    [("refresh_token", False, False), ("refresh_token", True, False), ("next_token", True, True)],
)
def test_oauth_refresh_response_redacts_tokens(
    requests_mock, refresh_token_name: str, single_use: bool, nested: bool
) -> None:
    token_endpoint = "https://oauth.example.com/token"
    rotated_access_token = "updated-access-token"
    rotated_refresh_token = 'updated-refresh-"token"'
    client_secret = "test-client-secret"
    old_refresh_token = "original-refresh-token"
    refresh_response = {
        "access_token": rotated_access_token,
        refresh_token_name: rotated_refresh_token,
        "expires_in": 3600,
    }
    requests_mock.post(
        token_endpoint, json={"data": [refresh_response]} if nested else refresh_response
    )
    requests_mock.get(f"{_stream_url_base}/v3/marketing/lists", json=MOCK_RESPONSE)
    config = copy.deepcopy(TEST_READ_CONFIG)
    config["credentials"] = {
        "client_id": "test-client",
        "client_secret": client_secret,
        "refresh_token": old_refresh_token,
    }
    manifest = config["__injected_declarative_manifest"]
    manifest["spec"]["connection_specification"]["properties"]["credentials"] = {
        "type": "object",
        "properties": {
            "client_id": {"type": "string"},
            "client_secret": {"type": "string", "airbyte_secret": True},
            "refresh_token": {"type": "string", "airbyte_secret": True},
        },
    }
    authenticator = {
        "type": "OAuthAuthenticator",
        "token_refresh_endpoint": token_endpoint,
        "client_id": "{{ config.credentials.client_id }}",
        "client_secret": "{{ config.credentials.client_secret }}",
        "refresh_token": "{{ config.credentials.refresh_token }}",
    }
    if single_use:
        authenticator["refresh_token_updater"] = {"refresh_token_name": refresh_token_name}
    manifest["definitions"]["retriever"]["requester"]["authenticator"] = authenticator
    catalog = ConfiguredAirbyteCatalogSerializer.load(CONFIGURED_CATALOG)
    limits = TestLimits(max_records=10, max_pages_per_slice=1, max_slices=1)
    source = create_source(config, limits, catalog)

    output = handle_connector_builder_request(source, "test_read", config, catalog, [], limits)

    data = output.record.data
    if single_use:
        assert data["latest_config_update"]["credentials"]["refresh_token"] == rotated_refresh_token
    else:
        assert data["latest_config_update"] is None
    [auth_exchange] = [
        request for request in data["auxiliary_requests"] if request["type"] == "AUTH"
    ]
    expected_response = {
        "access_token": "****",
        refresh_token_name: "****",
        "expires_in": 3600,
    }
    assert json.loads(auth_exchange["response"]["body"]) == (
        {"data": [expected_response]} if nested else expected_response
    )
    debug_output = json.dumps(
        {key: data[key] for key in ("logs", "slices", "auxiliary_requests")}, default=str
    )
    for token in (client_secret, old_refresh_token, rotated_access_token, rotated_refresh_token):
        assert token not in debug_output


@patch("traceback.TracebackException.from_exception")
def test_read_returns_error_response(mock_from_exception):
    class MockDeclarativeStream:
        @property
        def primary_key(self):
            return [[]]

        @property
        def cursor_field(self):
            return []

        @property
        def name(self):
            return _stream_name

    class MockConcurrentDeclarativeSource:
        def streams(self, config):
            return [MockDeclarativeStream()]

        def read(self, logger, config, catalog, state):
            raise ValueError("error_message")

        def spec(self, logger: logging.Logger) -> ConnectorSpecification:
            connector_specification = mock.Mock()
            connector_specification.connectionSpecification = {}
            return connector_specification

        def deprecation_warnings(self) -> List[AirbyteLogMessage]:
            return []

        @property
        def check_config_against_spec(self) -> Literal[False]:
            return False

    stack_trace = "a stack trace"
    mock_from_exception.return_value = stack_trace

    source = MockConcurrentDeclarativeSource()
    limits = TestLimits()
    response = read_stream(
        source,
        TEST_READ_CONFIG,
        ConfiguredAirbyteCatalogSerializer.load(CONFIGURED_CATALOG),
        _A_STATE,
        limits,
    )

    expected_stream_read = StreamRead(
        logs=[LogMessage("error_message", "ERROR", "error_message", "a stack trace")],
        slices=[],
        test_read_limit_reached=False,
        auxiliary_requests=[],
        inferred_schema=None,
        inferred_datetime_formats={},
        latest_config_update=None,
    )

    expected_message = AirbyteMessage(
        type=MessageType.RECORD,
        record=AirbyteRecordMessage(
            stream=_stream_name, data=dataclasses.asdict(expected_stream_read), emitted_at=1
        ),
    )
    response.record.emitted_at = 1
    assert response == expected_message


def test_handle_429_response():
    response = _create_429_page_response(
        {"result": [{"error": "too many requests"}], "_metadata": {"next": "next"}}
    )

    config = copy.deepcopy(TEST_READ_CONFIG)

    # Add backoff strategy to avoid default endless backoff loop
    config["__injected_declarative_manifest"]["definitions"]["retriever"]["requester"][
        "error_handler"
    ] = {"backoff_strategies": [{"type": "ConstantBackoffStrategy", "backoff_time_in_seconds": 5}]}

    limits = TestLimits()
    catalog = ConfiguredAirbyteCatalogSerializer.load(CONFIGURED_CATALOG)
    source = create_source(
        config=config,
        limits=limits,
        catalog=catalog,
        state=None,
    )

    with patch("requests.Session.send", return_value=response) as mock_send:
        response = handle_connector_builder_request(
            source,
            "test_read",
            config,
            catalog,
            _A_PER_PARTITION_STATE,
            limits,
        )

        # The test read will attempt a read for 5 partitions, and attempt 1 request
        # each time that will not be retried
        assert mock_send.call_count == 5


@pytest.mark.parametrize(
    "command",
    [
        pytest.param("check", id="test_check_command_error"),
        pytest.param("spec", id="test_spec_command_error"),
        pytest.param("discover", id="test_discover_command_error"),
        pytest.param(None, id="test_command_is_none_error"),
        pytest.param("", id="test_command_is_empty_error"),
    ],
)
def test_invalid_protocol_command(command, valid_resolve_manifest_config_file):
    config = copy.deepcopy(RESOLVE_MANIFEST_CONFIG)
    config["__command"] = "resolve_manifest"
    with pytest.raises(SystemExit):
        handle_request(
            [command, "--config", str(valid_resolve_manifest_config_file), "--catalog", ""]
        )


def test_missing_command(valid_resolve_manifest_config_file):
    with pytest.raises(SystemExit):
        handle_request(["--config", str(valid_resolve_manifest_config_file), "--catalog", ""])


def test_missing_catalog(valid_resolve_manifest_config_file):
    with pytest.raises(SystemExit):
        handle_request(["read", "--config", str(valid_resolve_manifest_config_file)])


def test_missing_config(valid_resolve_manifest_config_file):
    with pytest.raises(SystemExit):
        handle_request(["read", "--catalog", str(valid_resolve_manifest_config_file)])


def test_invalid_config_command(invalid_config_file, dummy_catalog):
    with pytest.raises(ValueError):
        handle_request(
            [
                "read",
                "--config",
                str(invalid_config_file),
                "--catalog",
                str(dummy_catalog),
            ],
        )


@pytest.fixture
def manifest_declarative_source():
    return mock.Mock(spec=ConcurrentDeclarativeSource, autospec=True)


def create_mock_retriever(name, url_base, path):
    http_stream = mock.Mock(spec=SimpleRetriever, autospec=True)
    http_stream.name = name
    http_stream.requester = MagicMock()
    http_stream.requester.get_url_base.return_value = url_base
    http_stream.requester.get_path.return_value = path
    http_stream._paginator_path.return_value = None
    return http_stream


@pytest.mark.parametrize(
    "test_name, config, expected_max_records, expected_max_slices, expected_max_pages_per_slice",
    [
        (
            "test_no_test_read_config",
            {},
            TestLimits.DEFAULT_MAX_RECORDS,
            TestLimits.DEFAULT_MAX_SLICES,
            TestLimits.DEFAULT_MAX_PAGES_PER_SLICE,
        ),
        (
            "test_no_values_set",
            {"__test_read_config": {}},
            TestLimits.DEFAULT_MAX_RECORDS,
            TestLimits.DEFAULT_MAX_SLICES,
            TestLimits.DEFAULT_MAX_PAGES_PER_SLICE,
        ),
        (
            "test_values_are_set",
            {"__test_read_config": {"max_slices": 1, "max_pages_per_slice": 2, "max_records": 3}},
            3,
            1,
            2,
        ),
    ],
)
def test_get_limits(
    test_name, config, expected_max_records, expected_max_slices, expected_max_pages_per_slice
):
    limits = get_limits(config)
    assert limits.max_records == expected_max_records
    assert limits.max_pages_per_slice == expected_max_pages_per_slice
    assert limits.max_slices == expected_max_slices


def test_create_source():
    max_records = 3
    max_pages_per_slice = 2
    max_slices = 1
    limits = TestLimits(max_records, max_pages_per_slice, max_slices)

    config = {"__injected_declarative_manifest": MANIFEST}

    source = create_source(config=config, limits=limits, catalog=None, state=None)

    assert isinstance(source, ConcurrentDeclarativeSource)
    assert source._constructor._limit_pages_fetched_per_slice == limits.max_pages_per_slice
    assert source._constructor._limit_slices_fetched == limits.max_slices
    assert source._constructor._disable_cache


def test_create_source_marks_manifest_untrusted():
    """A Connector Builder manifest is caller-supplied, so its factory must be untrusted.

    This is the invariant that gates custom-component execution independently of the config
    contents, so it cannot be defeated by a manifest that manipulates its own config.
    """
    source = create_source(
        config={"__injected_declarative_manifest": MANIFEST}, limits=None, catalog=None, state=None
    )

    assert source._constructor._custom_components_trusted is False


_GATE_BYPASS_STREAM = {
    "type": "DeclarativeStream",
    "name": "s",
    "retriever": {
        "type": "SimpleRetriever",
        "requester": {
            "type": "HttpRequester",
            "url_base": "https://example.com",
            "path": "/",
        },
        "record_selector": {
            "type": "RecordSelector",
            "extractor": {
                "type": "CustomRecordExtractor",
                "class_name": "not_a_real_module.NotAThing",
            },
        },
    },
    "schema_loader": {
        "type": "InlineSchemaLoader",
        "schema": {"type": "object", "properties": {}},
    },
}


def test_spec_level_custom_component_is_gated(monkeypatch):
    """A `Custom*` component in `spec.config_normalization_rules` must honor the gate.

    The spec component is built with an empty config, so the config-key provenance signal is
    absent there; the untrusted-factory flag is what keeps the gate active. A non-existent
    `class_name` proves the gate fires *before* the class is resolved (otherwise the failure
    would be a class-resolution `ValueError`, not `AirbyteCustomCodeNotPermittedError`).
    """
    monkeypatch.delenv(ENV_VAR_ALLOW_CUSTOM_CODE, raising=False)
    manifest = {
        "type": "DeclarativeSource",
        "version": "6.0.0",
        "check": {"type": "CheckStream", "stream_names": ["s"]},
        "spec": {
            "type": "Spec",
            "connection_specification": {"type": "object", "properties": {}},
            "config_normalization_rules": {
                "type": "ConfigNormalizationRules",
                "transformations": [
                    {
                        "type": "CustomConfigTransformation",
                        "class_name": "not_a_real_module.NotAThing",
                    }
                ],
            },
        },
        "streams": [_GATE_BYPASS_STREAM],
    }

    with pytest.raises(AirbyteCustomCodeNotPermittedError):
        create_source(
            config={"__injected_declarative_manifest": manifest},
            limits=None,
            catalog=None,
            state=None,
        )


def test_config_strip_does_not_bypass_custom_code_gate(monkeypatch):
    """A manifest that strips its own provenance key must not escape the gate.

    A plain `ConfigRemoveFields` removing `__injected_declarative_manifest` runs before streams
    are built, defeating the config-key signal. The untrusted-factory flag does not live in the
    config, so a stream-level `Custom*` component stays gated.
    """
    monkeypatch.delenv(ENV_VAR_ALLOW_CUSTOM_CODE, raising=False)
    manifest = {
        "type": "DeclarativeSource",
        "version": "6.0.0",
        "check": {"type": "CheckStream", "stream_names": ["s"]},
        "spec": {
            "type": "Spec",
            "connection_specification": {"type": "object", "properties": {}},
            "config_normalization_rules": {
                "type": "ConfigNormalizationRules",
                "transformations": [
                    {
                        "type": "ConfigRemoveFields",
                        "field_pointers": [["__injected_declarative_manifest"]],
                    }
                ],
            },
        },
        "streams": [_GATE_BYPASS_STREAM],
    }
    config = {"__injected_declarative_manifest": manifest}

    source = create_source(config=config, limits=None, catalog=None, state=None)

    with pytest.raises(AirbyteCustomCodeNotPermittedError):
        source.streams(config)


def request_log_message(request: dict) -> AirbyteMessage:
    return AirbyteMessage(
        type=Type.LOG,
        log=AirbyteLogMessage(level=Level.INFO, message=f"request:{json.dumps(request)}"),
    )


def response_log_message(response: dict) -> AirbyteMessage:
    return AirbyteMessage(
        type=Type.LOG,
        log=AirbyteLogMessage(level=Level.INFO, message=f"response:{json.dumps(response)}"),
    )


def _create_request():
    url = "https://example.com/api"
    headers = {"Content-Type": "application/json"}
    return requests.Request("POST", url, headers=headers, json={"key": "value"}).prepare()


def _create_response(body, request):
    response = requests.Response()
    response.status_code = 200
    response._content = bytes(json.dumps(body), "utf-8")
    response.headers["Content-Type"] = "application/json"
    response.request = request
    return response


def _create_429_response(body, request):
    response = requests.Response()
    response.status_code = 429
    response._content = bytes(json.dumps(body), "utf-8")
    response.headers["Content-Type"] = "application/json"
    response.request = request
    return response


def _create_page_response(response_body):
    request = _create_request()
    return _create_response(response_body, request)


def _create_429_page_response(response_body):
    request = _create_request()
    return _create_429_response(response_body, request)


@patch.object(
    requests.Session,
    "send",
    side_effect=(
        _create_page_response({"result": [{"id": 0}, {"id": 1}], "_metadata": {"next": "next"}}),
        _create_page_response({"result": [{"id": 2}], "_metadata": {"next": "next"}}),
    )
    * 10,
)
def test_read_source(mock_http_stream):
    """
    This test sort of acts as an integration test for the connector builder.

    Each slice has two pages
    The first page has two records
    The second page one record

    The response._metadata.next field in the first page tells the paginator to fetch the next page.
    """
    max_records = 100
    max_pages_per_slice = 2
    max_slices = 3
    limits = TestLimits(max_records, max_pages_per_slice, max_slices)

    catalog = ConfiguredAirbyteCatalog(
        streams=[
            ConfiguredAirbyteStream(
                stream=AirbyteStream(
                    name=_stream_name, json_schema={}, supported_sync_modes=[SyncMode.full_refresh]
                ),
                sync_mode=SyncMode.full_refresh,
                destination_sync_mode=DestinationSyncMode.append,
            )
        ]
    )

    config = {"__injected_declarative_manifest": MANIFEST}

    source = create_source(config=config, limits=limits, catalog=catalog, state=None)

    output_data = read_stream(source, config, catalog, _A_PER_PARTITION_STATE, limits).record.data
    slices = output_data["slices"]

    assert len(slices) == max_slices
    for s in slices:
        pages = s["pages"]
        assert len(pages) == max_pages_per_slice

        first_page, second_page = pages[0], pages[1]
        assert len(first_page["records"]) == _page_size
        assert len(second_page["records"]) == 1

    streams = source.streams(config)
    for s in streams:
        retriever = get_retriever(s)
        assert isinstance(retriever, SimpleRetriever)
        assert isinstance(
            s._stream_partition_generator._stream_slicer, StreamSlicerTestReadDecorator
        )


@patch.object(
    requests.Session,
    "send",
    side_effect=(
        _create_page_response({"result": [{"id": 0}, {"id": 1}], "_metadata": {"next": "next"}}),
        _create_page_response({"result": [{"id": 2}], "_metadata": {"next": "next"}}),
    ),
)
def test_read_source_single_page_single_slice(mock_http_stream):
    max_records = 100
    max_pages_per_slice = 1
    max_slices = 1
    limits = TestLimits(max_records, max_pages_per_slice, max_slices)

    catalog = ConfiguredAirbyteCatalog(
        streams=[
            ConfiguredAirbyteStream(
                stream=AirbyteStream(
                    name=_stream_name, json_schema={}, supported_sync_modes=[SyncMode.full_refresh]
                ),
                sync_mode=SyncMode.full_refresh,
                destination_sync_mode=DestinationSyncMode.append,
            )
        ]
    )

    config = {"__injected_declarative_manifest": MANIFEST}

    source = create_source(config=config, limits=limits, catalog=catalog, state=None)

    output_data = read_stream(source, config, catalog, _A_PER_PARTITION_STATE, limits).record.data
    slices = output_data["slices"]

    assert len(slices) == max_slices
    for s in slices:
        pages = s["pages"]
        assert len(pages) == max_pages_per_slice

        first_page = pages[0]
        assert len(first_page["records"]) == _page_size

    streams = source.streams(config)
    for s in streams:
        retriever = get_retriever(s)
        assert isinstance(retriever, SimpleRetriever)
        assert isinstance(
            s._stream_partition_generator._stream_slicer, StreamSlicerTestReadDecorator
        )


@pytest.mark.parametrize(
    "deployment_mode, url_base, expected_error",
    [
        pytest.param(
            "CLOUD",
            "https://airbyte.com/api/v1/characters",
            None,
            id="test_cloud_read_with_public_endpoint",
        ),
        pytest.param(
            "CLOUD",
            "https://10.0.27.27",
            "AirbyteTracedException",
            id="test_cloud_read_with_private_endpoint",
        ),
        pytest.param(
            "CLOUD",
            "https://localhost:80/api/v1/cast",
            "AirbyteTracedException",
            id="test_cloud_read_with_localhost",
        ),
        pytest.param(
            "CLOUD",
            "http://unsecured.protocol/api/v1",
            "InvalidSchema",
            id="test_cloud_read_with_unsecured_endpoint",
        ),
        pytest.param(
            "CLOUD",
            "https://domainwithoutextension",
            "Invalid URL",
            id="test_cloud_read_with_invalid_url_endpoint",
        ),
        pytest.param(
            "COMMUNITY",
            "https://airbyte.com/api/v1/",
            None,
            id="test_oss_read_with_public_endpoint",
        ),
        pytest.param(
            "COMMUNITY",
            "https://10.0.27.27/api/v1/",
            None,
            id="test_oss_read_with_private_endpoint",
        ),
    ],
)
@patch.object(requests.Session, "send", _mocked_send)
def test_handle_read_external_requests(deployment_mode, url_base, expected_error):
    """
    This test acts like an integration test for the connector builder when it receives Test Read requests.

    The scenario being tested is whether requests should be denied if they are done on an unsecure channel or are made to internal
    endpoints when running on Cloud or OSS deployments
    """

    limits = TestLimits(max_records=100, max_pages_per_slice=1, max_slices=1)

    catalog = ConfiguredAirbyteCatalog(
        streams=[
            ConfiguredAirbyteStream(
                stream=AirbyteStream(
                    name=_stream_name, json_schema={}, supported_sync_modes=[SyncMode.full_refresh]
                ),
                sync_mode=SyncMode.full_refresh,
                destination_sync_mode=DestinationSyncMode.append,
            )
        ]
    )

    test_manifest = copy.deepcopy(MANIFEST)
    test_manifest["streams"][0]["$parameters"]["url_base"] = url_base
    config = {"__injected_declarative_manifest": test_manifest}

    source = create_source(config=config, limits=limits, catalog=catalog, state=None)

    with mock.patch.dict(os.environ, {"AIRBYTE_EDITION": deployment_mode}, clear=False):
        output_data = read_stream(
            source, config, catalog, _A_PER_PARTITION_STATE, limits
        ).record.data
        if expected_error:
            assert len(output_data["logs"]) > 0, (
                "Expected at least one log message with the expected error"
            )
            error_message = output_data["logs"][0]
            assert error_message["level"] == "ERROR"
            assert expected_error in error_message["stacktrace"]
        else:
            page_records = output_data["slices"][0]["pages"][0]
            assert len(page_records) == len(MOCK_RESPONSE["result"])


@pytest.mark.parametrize(
    "deployment_mode, token_url, expected_error",
    [
        pytest.param(
            "CLOUD",
            "https://airbyte.com/tokens/bearer",
            None,
            id="test_cloud_read_with_public_endpoint",
        ),
        pytest.param(
            "CLOUD",
            "https://10.0.27.27/tokens/bearer",
            "OAuth access token refresh request failed.",
            id="test_cloud_read_with_private_endpoint",
        ),
        pytest.param(
            "CLOUD",
            "http://unsecured.protocol/tokens/bearer",
            "Invalid Protocol Scheme",
            id="test_cloud_read_with_unsecured_endpoint",
        ),
        pytest.param(
            "CLOUD",
            "https://domainwithoutextension",
            "Invalid URL",
            id="test_cloud_read_with_invalid_url_endpoint",
        ),
        pytest.param(
            "COMMUNITY",
            "https://airbyte.com/tokens/bearer",
            None,
            id="test_oss_read_with_public_endpoint",
        ),
        pytest.param(
            "COMMUNITY",
            "https://10.0.27.27/tokens/bearer",
            None,
            id="test_oss_read_with_private_endpoint",
        ),
    ],
)
@patch.object(requests.Session, "send", _mocked_send)
def test_handle_read_external_oauth_request(deployment_mode, token_url, expected_error):
    """
    This test acts like an integration test for the connector builder when it receives Test Read requests.

    The scenario being tested is whether requests should be denied if they are done on an unsecure channel or are made to internal
    endpoints when running on Cloud or OSS deployments
    """

    limits = TestLimits(max_records=100, max_pages_per_slice=1, max_slices=1)

    catalog = ConfiguredAirbyteCatalog(
        streams=[
            ConfiguredAirbyteStream(
                stream=AirbyteStream(
                    name=_stream_name, json_schema={}, supported_sync_modes=[SyncMode.full_refresh]
                ),
                sync_mode=SyncMode.full_refresh,
                destination_sync_mode=DestinationSyncMode.append,
            )
        ]
    )

    oauth_authenticator_config: dict[str, str] = {
        "type": "OAuthAuthenticator",
        "token_refresh_endpoint": token_url,
        "client_id": "greta",
        "client_secret": "teo",
        "refresh_token": "john",
    }

    test_manifest = copy.deepcopy(MANIFEST)
    test_manifest["definitions"]["retriever"]["requester"]["authenticator"] = (
        oauth_authenticator_config
    )
    config = {"__injected_declarative_manifest": test_manifest}

    source = create_source(config=config, limits=limits, catalog=catalog, state=None)

    with mock.patch.dict(os.environ, {"AIRBYTE_EDITION": deployment_mode}, clear=False):
        output_data = read_stream(
            source, config, catalog, _A_PER_PARTITION_STATE, limits
        ).record.data
        if expected_error:
            assert len(output_data["logs"]) > 0, (
                "Expected at least one log message with the expected error"
            )
            error_message = output_data["logs"][0]
            assert error_message["level"] == "ERROR"
            assert expected_error in error_message["stacktrace"]


@pytest.mark.parametrize("header_name", ["X-Api-Key", "Authorization"])
@pytest.mark.parametrize(
    "final_location, allowed",
    [
        ("/records", True),
        ("https://API.SENDGRID.COM:443/records", True),
        ("//other.example/records", False),
        ("http://api.sendgrid.com/records", False),
        ("https://api.sendgrid.com:8443/records", False),
    ],
)
def test_builder_http_redirects_stay_on_origin(
    requests_mock, monkeypatch, header_name: str, final_location: str, allowed: bool
) -> None:
    monkeypatch.setenv("AIRBYTE_EDITION", "COMMUNITY")
    config = copy.deepcopy(TEST_READ_CONFIG)
    config["header_value"] = "test-header-value"
    retriever = config["__injected_declarative_manifest"]["definitions"]["retriever"]
    retriever.pop("partition_router")
    retriever.pop("paginator")
    retriever["requester"].pop("authenticator")
    retriever["requester"]["request_headers"] = {header_name: "{{ config.header_value }}"}

    requests_mock.get(
        f"{_stream_url_base}/v3/marketing/lists", status_code=302, headers={"Location": "/step"}
    )
    requests_mock.get(
        f"{_stream_url_base}/step", status_code=307, headers={"Location": final_location}
    )
    if allowed:
        final_url = (
            f"{_stream_url_base}{final_location}"
            if final_location.startswith("/")
            else final_location
        )
        requests_mock.get(final_url, json=MOCK_RESPONSE)
    catalog = ConfiguredAirbyteCatalogSerializer.load(CONFIGURED_CATALOG)
    limits = TestLimits(max_records=10, max_pages_per_slice=1, max_slices=1)
    source = create_source(config, limits, catalog)

    output = handle_connector_builder_request(source, "test_read", config, catalog, [], limits)

    expected_paths = ["/v3/marketing/lists", "/step"]
    if allowed:
        expected_paths.append("/records")
    assert [request.path for request in requests_mock.request_history] == expected_paths
    assert all(
        request.headers[header_name] == config["header_value"]
        for request in requests_mock.request_history
    )
    if allowed:
        assert output.record.data["slices"][0]["pages"][0]["records"] == MOCK_RESPONSE["result"]
    else:
        assert any(
            "different origin" in log["message"]
            for log in output.record.data["logs"]
            if log["level"] == "ERROR"
        )


def test_read_stream_exception_with_secrets():
    # Define the test parameters
    config = {"__injected_declarative_manifest": "test_manifest", "api_key": "super_secret_key"}
    catalog = ConfiguredAirbyteCatalog(
        streams=[
            ConfiguredAirbyteStream(
                stream=AirbyteStream(
                    name=_stream_name, json_schema={}, supported_sync_modes=[SyncMode.full_refresh]
                ),
                sync_mode=SyncMode.full_refresh,
                destination_sync_mode=DestinationSyncMode.append,
            )
        ]
    )
    state = []
    limits = TestLimits()

    # Add the secret to be filtered
    update_secrets([config["api_key"]])

    # Mock the source
    mock_source = MagicMock()

    # Patch the handler to raise an exception
    with patch(
        "airbyte_cdk.connector_builder.test_reader.TestReader.run_test_read"
    ) as mock_handler:
        mock_handler.side_effect = Exception("Test exception with secret key: super_secret_key")

        # Call the read_stream function and check for the correct error message
        response = read_stream(mock_source, config, catalog, state, limits)

        # Check if the error message contains the filtered secret
        filtered_message = filter_secrets("Test exception with secret key: super_secret_key")
        assert response.type == Type.TRACE
        assert filtered_message in response.trace.error.message
        assert "super_secret_key" not in response.trace.error.message


def test_full_resolve_manifest(valid_resolve_manifest_config_file):
    config = copy.deepcopy(RESOLVE_DYNAMIC_STREAM_MANIFEST_CONFIG)
    command = config["__command"]
    source = ConcurrentDeclarativeSource(
        catalog=None, config=config, state=None, source_config=DYNAMIC_STREAM_MANIFEST
    )
    limits = TestLimits(max_streams=2)
    with HttpMocker() as http_mocker:
        http_mocker.get(
            HttpRequest(url="https://api.test.com/parents"),
            HttpResponse(body=json.dumps([{"id": 1}, {"id": 2}])),
        )
        parent_ids = [1, 2]
        for parent_id in parent_ids:
            http_mocker.get(
                HttpRequest(url=f"https://api.test.com/parent/{parent_id}/items"),
                HttpResponse(
                    body=json.dumps(
                        [
                            {"id": 1, "name": "item_1"},
                            {"id": 2, "name": "item_2"},
                        ]
                    )
                ),
            )
        resolved_manifest = handle_connector_builder_request(
            source, command, config, create_configured_catalog("dummy_stream"), _A_STATE, limits
        )

    expected_resolved_manifest = {
        "version": "0.30.3",
        "definitions": {
            "retriever": {
                "paginator": {
                    "type": "DefaultPaginator",
                    "page_size": 2,
                    "page_size_option": {
                        "inject_into": "request_parameter",
                        "field_name": "page_size",
                    },
                    "page_token_option": {"inject_into": "path", "type": "RequestPath"},
                    "pagination_strategy": {
                        "type": "CursorPagination",
                        "cursor_value": "{{ response._metadata.next }}",
                        "page_size": 2,
                    },
                },
                "partition_router": {
                    "type": "ListPartitionRouter",
                    "values": ["0", "1", "2", "3", "4", "5", "6", "7"],
                    "cursor_field": "item_id",
                },
                "requester": {
                    "path": "/v3/marketing/lists",
                    "authenticator": {
                        "type": "BearerAuthenticator",
                        "api_token": "{{ config.apikey }}",
                    },
                    "request_parameters": {"a_param": "10"},
                },
                "record_selector": {"extractor": {"field_path": ["result"]}},
            }
        },
        "streams": [
            {
                "type": "DeclarativeStream",
                "retriever": {
                    "paginator": {
                        "type": "DefaultPaginator",
                        "page_size": 2,
                        "page_size_option": {
                            "inject_into": "request_parameter",
                            "field_name": "page_size",
                            "type": "RequestOption",
                            "name": "stream_with_custom_requester",
                            "primary_key": "id",
                            "url_base": "https://api.sendgrid.com",
                            "$parameters": {
                                "name": "stream_with_custom_requester",
                                "primary_key": "id",
                                "url_base": "https://api.sendgrid.com",
                            },
                        },
                        "page_token_option": {
                            "inject_into": "path",
                            "type": "RequestPath",
                            "name": "stream_with_custom_requester",
                            "primary_key": "id",
                            "url_base": "https://api.sendgrid.com",
                            "$parameters": {
                                "name": "stream_with_custom_requester",
                                "primary_key": "id",
                                "url_base": "https://api.sendgrid.com",
                            },
                        },
                        "pagination_strategy": {
                            "type": "CursorPagination",
                            "cursor_value": "{{ response._metadata.next }}",
                            "page_size": 2,
                            "name": "stream_with_custom_requester",
                            "primary_key": "id",
                            "url_base": "https://api.sendgrid.com",
                            "$parameters": {
                                "name": "stream_with_custom_requester",
                                "primary_key": "id",
                                "url_base": "https://api.sendgrid.com",
                            },
                        },
                        "name": "stream_with_custom_requester",
                        "primary_key": "id",
                        "url_base": "https://api.sendgrid.com",
                        "$parameters": {
                            "name": "stream_with_custom_requester",
                            "primary_key": "id",
                            "url_base": "https://api.sendgrid.com",
                        },
                    },
                    "partition_router": {
                        "type": "ListPartitionRouter",
                        "values": ["0", "1", "2", "3", "4", "5", "6", "7"],
                        "cursor_field": "item_id",
                        "name": "stream_with_custom_requester",
                        "primary_key": "id",
                        "url_base": "https://api.sendgrid.com",
                        "$parameters": {
                            "name": "stream_with_custom_requester",
                            "primary_key": "id",
                            "url_base": "https://api.sendgrid.com",
                        },
                    },
                    "requester": {
                        "path": "/v3/marketing/lists",
                        "authenticator": {
                            "type": "BearerAuthenticator",
                            "api_token": "{{ config.apikey }}",
                            "name": "stream_with_custom_requester",
                            "primary_key": "id",
                            "url_base": "https://api.sendgrid.com",
                            "$parameters": {
                                "name": "stream_with_custom_requester",
                                "primary_key": "id",
                                "url_base": "https://api.sendgrid.com",
                            },
                        },
                        "request_parameters": {"a_param": "10"},
                        "type": "HttpRequester",
                        "name": "stream_with_custom_requester",
                        "primary_key": "id",
                        "url_base": "https://api.sendgrid.com",
                        "$parameters": {
                            "name": "stream_with_custom_requester",
                            "primary_key": "id",
                            "url_base": "https://api.sendgrid.com",
                        },
                    },
                    "record_selector": {
                        "extractor": {
                            "field_path": ["result"],
                            "type": "DpathExtractor",
                            "name": "stream_with_custom_requester",
                            "primary_key": "id",
                            "url_base": "https://api.sendgrid.com",
                            "$parameters": {
                                "name": "stream_with_custom_requester",
                                "primary_key": "id",
                                "url_base": "https://api.sendgrid.com",
                            },
                        },
                        "type": "RecordSelector",
                        "name": "stream_with_custom_requester",
                        "primary_key": "id",
                        "url_base": "https://api.sendgrid.com",
                        "$parameters": {
                            "name": "stream_with_custom_requester",
                            "primary_key": "id",
                            "url_base": "https://api.sendgrid.com",
                        },
                    },
                    "type": "SimpleRetriever",
                    "name": "stream_with_custom_requester",
                    "primary_key": "id",
                    "url_base": "https://api.sendgrid.com",
                    "$parameters": {
                        "name": "stream_with_custom_requester",
                        "primary_key": "id",
                        "url_base": "https://api.sendgrid.com",
                    },
                },
                "name": "stream_with_custom_requester",
                "primary_key": "id",
                "url_base": "https://api.sendgrid.com",
                "$parameters": {
                    "name": "stream_with_custom_requester",
                    "primary_key": "id",
                    "url_base": "https://api.sendgrid.com",
                },
                "dynamic_stream_name": None,
            },
            {
                "type": "DeclarativeStream",
                "name": "parent_1_item_1",
                "primary_key": [],
                "schema_loader": {
                    "type": "InlineSchemaLoader",
                    "schema": {
                        "$schema": "http://json-schema.org/schema#",
                        "properties": {"ABC": {"type": "number"}, "AED": {"type": "number"}},
                        "type": "object",
                    },
                },
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {
                        "type": "HttpRequester",
                        "url_base": "https://api.test.com",
                        "path": "1/1",
                        "http_method": "GET",
                        "authenticator": {
                            "type": "ApiKeyAuthenticator",
                            "header": "apikey",
                            "api_token": "{{ config['api_key'] }}",
                        },
                    },
                    "record_selector": {
                        "type": "RecordSelector",
                        "extractor": {"type": "DpathExtractor", "field_path": []},
                    },
                    "paginator": {"type": "NoPagination"},
                },
                "dynamic_stream_name": "TestDynamicStream",
            },
            {
                "type": "DeclarativeStream",
                "name": "parent_1_item_2",
                "primary_key": [],
                "schema_loader": {
                    "type": "InlineSchemaLoader",
                    "schema": {
                        "$schema": "http://json-schema.org/schema#",
                        "properties": {"ABC": {"type": "number"}, "AED": {"type": "number"}},
                        "type": "object",
                    },
                },
                "retriever": {
                    "type": "SimpleRetriever",
                    "requester": {
                        "type": "HttpRequester",
                        "url_base": "https://api.test.com",
                        "path": "1/2",
                        "http_method": "GET",
                        "authenticator": {
                            "type": "ApiKeyAuthenticator",
                            "header": "apikey",
                            "api_token": "{{ config['api_key'] }}",
                        },
                    },
                    "record_selector": {
                        "type": "RecordSelector",
                        "extractor": {"type": "DpathExtractor", "field_path": []},
                    },
                    "paginator": {"type": "NoPagination"},
                },
                "dynamic_stream_name": "TestDynamicStream",
            },
        ],
        "check": {"type": "CheckStream", "stream_names": ["lists"]},
        "spec": {
            "connection_specification": {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "type": "object",
                "required": [],
                "properties": {},
                "additionalProperties": True,
            },
            "type": "Spec",
        },
        "dynamic_streams": [
            {
                "type": "DynamicDeclarativeStream",
                "name": "TestDynamicStream",
                "stream_template": {
                    "type": "DeclarativeStream",
                    "name": "",
                    "primary_key": [],
                    "schema_loader": {
                        "type": "InlineSchemaLoader",
                        "schema": {
                            "$schema": "http://json-schema.org/schema#",
                            "properties": {"ABC": {"type": "number"}, "AED": {"type": "number"}},
                            "type": "object",
                        },
                    },
                    "retriever": {
                        "type": "SimpleRetriever",
                        "requester": {
                            "type": "HttpRequester",
                            "url_base": "https://api.test.com",
                            "path": "",
                            "http_method": "GET",
                            "authenticator": {
                                "type": "ApiKeyAuthenticator",
                                "header": "apikey",
                                "api_token": "{{ config['api_key'] }}",
                            },
                        },
                        "record_selector": {
                            "type": "RecordSelector",
                            "extractor": {"type": "DpathExtractor", "field_path": []},
                        },
                        "paginator": {"type": "NoPagination"},
                    },
                },
                "components_resolver": {
                    "type": "HttpComponentsResolver",
                    "retriever": {
                        "type": "SimpleRetriever",
                        "requester": {
                            "type": "HttpRequester",
                            "url_base": "https://api.test.com",
                            "path": "parent/{{ stream_partition.parent_id }}/items",
                            "http_method": "GET",
                            "authenticator": {
                                "type": "ApiKeyAuthenticator",
                                "header": "apikey",
                                "api_token": "{{ config['api_key'] }}",
                            },
                            "use_cache": True,
                        },
                        "record_selector": {
                            "type": "RecordSelector",
                            "extractor": {"type": "DpathExtractor", "field_path": []},
                        },
                        "paginator": {"type": "NoPagination"},
                        "partition_router": {
                            "type": "SubstreamPartitionRouter",
                            "parent_stream_configs": [
                                {
                                    "type": "ParentStreamConfig",
                                    "parent_key": "id",
                                    "partition_field": "parent_id",
                                    "stream": {
                                        "type": "DeclarativeStream",
                                        "name": "parent",
                                        "retriever": {
                                            "type": "SimpleRetriever",
                                            "requester": {
                                                "type": "HttpRequester",
                                                "url_base": "https://api.test.com",
                                                "path": "/parents",
                                                "http_method": "GET",
                                                "authenticator": {
                                                    "type": "ApiKeyAuthenticator",
                                                    "header": "apikey",
                                                    "api_token": "{{ config['api_key'] }}",
                                                },
                                            },
                                            "record_selector": {
                                                "type": "RecordSelector",
                                                "extractor": {
                                                    "type": "DpathExtractor",
                                                    "field_path": [],
                                                },
                                            },
                                        },
                                        "schema_loader": {
                                            "type": "InlineSchemaLoader",
                                            "schema": {
                                                "$schema": "http://json-schema.org/schema#",
                                                "properties": {"id": {"type": "integer"}},
                                                "type": "object",
                                            },
                                        },
                                    },
                                }
                            ],
                        },
                    },
                    "components_mapping": [
                        {
                            "type": "ComponentMappingDefinition",
                            "field_path": ["name"],
                            "value": "parent_{{stream_slice['parent_id']}}_{{components_values['name']}}",
                        },
                        {
                            "type": "ComponentMappingDefinition",
                            "field_path": ["retriever", "requester", "path"],
                            "value": "{{ stream_slice['parent_id'] }}/{{ components_values['id'] }}",
                        },
                    ],
                },
            }
        ],
        "type": "DeclarativeSource",
    }
    assert resolved_manifest.record.data["manifest"] == expected_resolved_manifest
    assert resolved_manifest.record.stream == "full_resolve_manifest"


_PAGE_SIZE_REDUCTION_STREAM_NAME = "reducing_stream"
_PAGE_SIZE_REDUCTION_MANIFEST = {
    "version": "0.30.3",
    "type": "DeclarativeSource",
    "check": {"type": "CheckStream", "stream_names": [_PAGE_SIZE_REDUCTION_STREAM_NAME]},
    "streams": [
        {
            "type": "DeclarativeStream",
            "name": _PAGE_SIZE_REDUCTION_STREAM_NAME,
            "schema_loader": {"type": "InlineSchemaLoader", "schema": {"type": "object"}},
            "retriever": {
                "type": "SimpleRetriever",
                "page_size_reduction": {"type": "PageSizeReduction"},
                "requester": {
                    "type": "HttpRequester",
                    "url_base": "https://demonslayers.com/api/v1/",
                    "path": "hashiras",
                    "http_method": "GET",
                    "error_handler": {
                        "type": "DefaultErrorHandler",
                        "response_filters": [
                            {
                                "type": "HttpResponseFilter",
                                "http_codes": [502],
                                "action": "REDUCE_PAGE_SIZE",
                            }
                        ],
                    },
                },
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "DpathExtractor", "field_path": ["result"]},
                },
                "paginator": {
                    "type": "DefaultPaginator",
                    "page_size_option": {
                        "type": "RequestOption",
                        "inject_into": "request_parameter",
                        "field_name": "first",
                    },
                    # `page_size_reduction` rejects a RequestPath page token: the next-page URL built by the
                    # API already carries the page size, so the reduced one would be sent next to it.
                    "page_token_option": {
                        "type": "RequestOption",
                        "inject_into": "request_parameter",
                        "field_name": "after",
                    },
                    "pagination_strategy": {
                        "type": "CursorPagination",
                        "page_size": 100,
                        "cursor_value": "{{ response._metadata.next }}",
                        "stop_condition": "{{ not response._metadata.next }}",
                    },
                },
            },
        }
    ],
    "spec": {
        "connection_specification": {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "required": [],
            "properties": {},
        },
        "documentation_url": "https://example.org",
        "type": "Spec",
    },
}


def _create_502_page_response():
    response = requests.Response()
    response.status_code = 502
    response._content = b"{}"
    response.headers["Content-Type"] = "application/json"
    response.request = _create_request()
    return response


@patch("airbyte_cdk.sources.declarative.retrievers.page_size_reducer.time.sleep", lambda _: None)
@patch.object(
    requests.Session,
    "send",
    side_effect=(
        _create_502_page_response(),
        _create_page_response({"result": [{"id": 0}], "_metadata": {"next": "next"}}),
        _create_page_response({"result": [{"id": 1}], "_metadata": {}}),
    ),
)
def test_given_page_size_reduction_when_test_read_then_the_retry_does_not_count_as_a_page(
    mock_http_stream,
):
    """
    The Connector Builder bounds a slice by the number of request/response logs it sees, not by the paginator's
    own counter. A response that only triggers a reduction is never a page of the stream, so counting it would
    show empty error pages and report "limit reached" on a read that merely retried.
    """
    # three responses are served but only two of them are pages, so the limit is not reached
    limits = TestLimits(max_records=100, max_pages_per_slice=3, max_slices=2)
    catalog = ConfiguredAirbyteCatalog(
        streams=[
            ConfiguredAirbyteStream(
                stream=AirbyteStream(
                    name=_PAGE_SIZE_REDUCTION_STREAM_NAME,
                    json_schema={},
                    supported_sync_modes=[SyncMode.full_refresh],
                ),
                sync_mode=SyncMode.full_refresh,
                destination_sync_mode=DestinationSyncMode.append,
            )
        ]
    )
    config = {"__injected_declarative_manifest": _PAGE_SIZE_REDUCTION_MANIFEST}
    source = create_source(config=config, limits=limits, catalog=catalog, state=None)

    output_data = read_stream(source, config, catalog, None, limits).record.data

    pages = output_data["slices"][0]["pages"]
    assert [page["response"]["status"] for page in pages] == [200, 200]
    assert [record["id"] for page in pages for record in page["records"]] == [0, 1]
    assert output_data["test_read_limit_reached"] is False
    # the failed attempt stays visible, just not as a page
    assert [
        auxiliary_request["response"]["status"]
        for auxiliary_request in output_data["auxiliary_requests"]
    ] == [502]
