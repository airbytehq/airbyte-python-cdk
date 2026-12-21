# Copyright (c) 2024 Airbyte, Inc., all rights reserved.

import json
import logging
import os
import re
import threading
import time
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import MagicMock, patch
from xml.etree import ElementTree

import pytest
import requests
from pympler import asizeof
from requests_cache import CachedRequest

from airbyte_cdk.models import FailureType, Level
from airbyte_cdk.sources.declarative.auth.oauth import DeclarativeOauth2Authenticator
from airbyte_cdk.sources.http_config import MAX_CONNECTION_POOL_SIZE
from airbyte_cdk.sources.http_logger import format_http_message
from airbyte_cdk.sources.message import InMemoryMessageRepository
from airbyte_cdk.sources.streams.call_rate import (
    CachedLimiterSession,
    LimiterSession,
    split_timeout_within_deadline,
)
from airbyte_cdk.sources.streams.http import HttpClient
from airbyte_cdk.sources.streams.http.error_handlers import (
    BackoffStrategy,
    ErrorMessageParser,
    ErrorResolution,
    HttpStatusErrorHandler,
    ResponseAction,
)
from airbyte_cdk.sources.streams.http.exceptions import (
    DefaultBackoffException,
    RateLimitBackoffException,
    RequestBodyException,
    UserDefinedBackoffException,
)
from airbyte_cdk.sources.streams.http.http_client import (
    MessageRepresentationAirbyteTracedErrors,
)
from airbyte_cdk.sources.streams.http.page_size_reduction_exception import (
    PageSizeReductionRequiredException,
)
from airbyte_cdk.sources.streams.http.request_window_split_exception import (
    RequestWindowSplitRequiredException,
)
from airbyte_cdk.sources.streams.http.requests_native_auth import (
    Oauth2Authenticator,
    TokenAuthenticator,
)
from airbyte_cdk.sources.streams.http.tcp_keepalive import TcpKeepaliveHTTPAdapter
from airbyte_cdk.utils.constants import ENV_REQUEST_CACHE_PATH
from airbyte_cdk.utils.datetime_helpers import ab_datetime_now
from airbyte_cdk.utils.traced_exception import AirbyteTracedException


def test_http_client():
    return HttpClient(name="StubHttpClient", logger=MagicMock())


def test_cache_http_client():
    return HttpClient(name="StubCacheHttpClient", logger=MagicMock(), use_cache=True)


def test_cache_filename():
    http_client = test_http_client()
    http_client.cache_filename == f"{http_client._name}.sqlite"


@pytest.mark.parametrize(
    "use_cache, expected_session",
    [
        (True, CachedLimiterSession),
        (False, LimiterSession),
    ],
)
def test_request_session_returns_valid_session(use_cache, expected_session):
    http_client = HttpClient(name="test", logger=MagicMock(), use_cache=use_cache)
    assert isinstance(http_client._request_session(), expected_session)


@pytest.mark.parametrize(
    "deduplicate_query_params, url, params, expected_url",
    [
        pytest.param(
            True,
            "https://test_base_url.com/v1/endpoint?param1=value1",
            {},
            "https://test_base_url.com/v1/endpoint?param1=value1",
            id="test_params_only_in_path",
        ),
        pytest.param(
            True,
            "https://test_base_url.com/v1/endpoint",
            {"param1": "value1"},
            "https://test_base_url.com/v1/endpoint?param1=value1",
            id="test_params_only_in_path",
        ),
        pytest.param(
            True,
            "https://test_base_url.com/v1/endpoint",
            None,
            "https://test_base_url.com/v1/endpoint",
            id="test_params_is_none_and_no_params_in_path",
        ),
        pytest.param(
            True,
            "https://test_base_url.com/v1/endpoint?param1=value1",
            None,
            "https://test_base_url.com/v1/endpoint?param1=value1",
            id="test_params_is_none_and_no_params_in_path",
        ),
        pytest.param(
            True,
            "https://test_base_url.com/v1/endpoint?param1=value1",
            {"param2": "value2"},
            "https://test_base_url.com/v1/endpoint?param1=value1&param2=value2",
            id="test_no_duplicate_params",
        ),
        pytest.param(
            True,
            "https://test_base_url.com/v1/endpoint?param1=value1",
            {"param1": "value1"},
            "https://test_base_url.com/v1/endpoint?param1=value1",
            id="test_duplicate_params_same_value",
        ),
        pytest.param(
            True,
            "https://test_base_url.com/v1/endpoint?param1=1",
            {"param1": 1},
            "https://test_base_url.com/v1/endpoint?param1=1",
            id="test_duplicate_params_same_value_not_string",
        ),
        pytest.param(
            True,
            "https://test_base_url.com/v1/endpoint?param1=value1",
            {"param1": "value2"},
            "https://test_base_url.com/v1/endpoint?param1=value1&param1=value2",
            id="test_duplicate_params_different_value",
        ),
        pytest.param(
            False,
            "https://test_base_url.com/v1/endpoint?param1=value1",
            {"param1": "value2"},
            "https://test_base_url.com/v1/endpoint?param1=value1&param1=value2",
            id="test_same_params_different_value_no_deduplication",
        ),
        pytest.param(
            False,
            "https://test_base_url.com/v1/endpoint?param1=value1",
            {"param1": "value1"},
            "https://test_base_url.com/v1/endpoint?param1=value1&param1=value1",
            id="test_same_params_same_value_no_deduplication",
        ),
    ],
)
def test_duplicate_request_params_are_deduped(deduplicate_query_params, url, params, expected_url):
    http_client = test_http_client()

    if expected_url is None:
        with pytest.raises(ValueError):
            http_client._create_prepared_request(
                http_method="get",
                url=url,
                dedupe_query_params=deduplicate_query_params,
                params=params,
            )
    else:
        prepared_request = http_client._create_prepared_request(
            http_method="get", url=url, dedupe_query_params=deduplicate_query_params, params=params
        )
        assert prepared_request.url == expected_url


def test_create_prepared_response_given_given_both_json_and_data_raises_request_body_exception():
    http_client = test_http_client()

    with pytest.raises(RequestBodyException):
        http_client._create_prepared_request(
            http_method="get",
            url="https://test_base_url.com/v1/endpoint",
            json={"test": "json"},
            data={"test": "data"},
        )


@pytest.mark.parametrize(
    "json, data",
    [
        ({"test": "json"}, None),
        (None, {"test": "data"}),
    ],
)
def test_create_prepared_response_given_either_json_or_data_returns_valid_request(json, data):
    http_client = test_http_client()
    prepared_request = http_client._create_prepared_request(
        http_method="get", url="https://test_base_url.com/v1/endpoint", json=json, data=data
    )
    assert prepared_request
    assert isinstance(prepared_request, requests.PreparedRequest)


def test_connection_pool():
    http_client = HttpClient(
        name="test", logger=MagicMock(), authenticator=TokenAuthenticator("test-token")
    )
    assert http_client._session.adapters["https://"]._pool_connections == 40


def test_valid_basic_send_request(mocker):
    http_client = test_http_client()
    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 200
    mocked_response.headers = {}
    mocker.patch.object(requests.Session, "send", return_value=mocked_response)
    returned_request, returned_response = http_client.send_request(
        http_method="get", url="https://test_base_url.com/v1/endpoint", request_kwargs={}
    )

    assert isinstance(returned_request, requests.PreparedRequest)
    assert returned_response == mocked_response


def test_send_raises_airbyte_traced_exception_with_fail_response_action():
    mocked_session = MagicMock(spec=requests.Session)
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                400: ErrorResolution(
                    ResponseAction.FAIL, FailureType.system_error, "test error message"
                )
            },
        ),
        session=mocked_session,
    )
    prepared_request = requests.PreparedRequest()
    mocked_response = requests.Response()
    mocked_response.status_code = 400
    mocked_session.send.return_value = mocked_response

    with pytest.raises(AirbyteTracedException):
        http_client._send(prepared_request, {})

    assert http_client._session.send.call_count == 1


def test_send_ignores_with_ignore_reponse_action_and_returns_response():
    mocked_session = MagicMock(spec=requests.Session)
    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 300
    mocked_response.headers = {}
    mocked_session.send.return_value = mocked_response
    mocked_logger = MagicMock(spec=logging.Logger)
    http_client = HttpClient(
        name="test",
        logger=mocked_logger,
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                300: ErrorResolution(
                    ResponseAction.IGNORE, FailureType.system_error, "test ignore message"
                )
            },
        ),
        session=mocked_session,
    )

    prepared_request = http_client._create_prepared_request(
        http_method="get", url="https://test_base_url.com/v1/endpoint"
    )

    returned_response = http_client._send(prepared_request, {})

    mocked_logger.info.call_count == 1
    assert isinstance(returned_response, requests.Response)
    assert returned_response == mocked_response


class CustomBackoffStrategy(BackoffStrategy):
    def __init__(self, backoff_time_value: float) -> None:
        self._backoff_time_value = backoff_time_value

    def backoff_time(self, *args, **kwargs) -> float:
        return self._backoff_time_value


@pytest.mark.parametrize(
    "backoff_time_value, exception_type",
    [(0.1, UserDefinedBackoffException), (None, DefaultBackoffException)],
)
def test_raises_backoff_exception_with_retry_response_action(
    mocker, backoff_time_value, exception_type
):
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                408: ErrorResolution(
                    ResponseAction.FAIL, FailureType.system_error, "test retry message"
                )
            },
        ),
        backoff_strategy=CustomBackoffStrategy(backoff_time_value=backoff_time_value),
    )
    prepared_request = http_client._create_prepared_request(
        http_method="get", url="https://test_base_url.com/v1/endpoint"
    )
    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 408
    mocked_response.headers = {}
    http_client._logger.info = MagicMock()

    mocker.patch.object(requests.Session, "send", return_value=mocked_response)
    mocker.patch.object(
        http_client._error_handler,
        "interpret_response",
        return_value=ErrorResolution(
            ResponseAction.RETRY, FailureType.system_error, "test retry message"
        ),
    )

    with pytest.raises(exception_type):
        http_client._send(prepared_request, {})


@pytest.mark.parametrize(
    "backoff_time_value, exception_type",
    [(0.1, UserDefinedBackoffException), (None, DefaultBackoffException)],
)
def test_raises_backoff_exception_with_response_with_unmapped_error(
    mocker, backoff_time_value, exception_type
):
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                408: ErrorResolution(
                    ResponseAction.FAIL, FailureType.system_error, "test retry message"
                )
            },
        ),
        backoff_strategy=CustomBackoffStrategy(backoff_time_value=backoff_time_value),
    )
    prepared_request = requests.PreparedRequest()
    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 508
    mocked_response.headers = {}
    mocked_response.ok = False

    mocker.patch.object(requests.Session, "send", return_value=mocked_response)

    with pytest.raises(exception_type):
        http_client._send(prepared_request, {})


@pytest.mark.usefixtures("mock_sleep")
def test_send_request_given_retry_response_action_retries_and_returns_valid_response():
    mocked_session = MagicMock(spec=requests.Session)
    valid_response = MagicMock(spec=requests.Response)
    valid_response.status_code = 200
    valid_response.ok = True
    valid_response.headers = {}
    call_count = 2

    def update_response(*args, **kwargs):
        if http_client._session.send.call_count == call_count:
            return valid_response
        else:
            retry_response = MagicMock(spec=requests.Response)
            retry_response.ok = False
            retry_response.status_code = 408
            retry_response.headers = {}
            return retry_response

    mocked_session.send.side_effect = update_response

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                408: ErrorResolution(
                    ResponseAction.RETRY, FailureType.system_error, "test retry message"
                )
            },
        ),
        session=mocked_session,
    )

    prepared_request = requests.PreparedRequest()

    returned_response = http_client._send_with_retry(prepared_request, request_kwargs={})

    assert http_client._session.send.call_count == call_count
    assert returned_response == valid_response


@pytest.mark.usefixtures("mock_sleep")
def test_evicting_requests_for_request_count():
    mocked_session = MagicMock(spec=requests.Session)
    valid_response = MagicMock(spec=requests.Response)
    valid_response.status_code = 200
    valid_response.ok = True
    valid_response.headers = {}
    call_count = 3

    def update_response(*args, **kwargs):
        nonlocal call_count
        if http_client._session.send.call_count == call_count:
            call_count += 3
            return valid_response
        else:
            retry_response = MagicMock(spec=requests.Response)
            retry_response.ok = False
            retry_response.status_code = 408
            retry_response.headers = {}
            return retry_response

    mocked_session.send.side_effect = update_response

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                408: ErrorResolution(
                    ResponseAction.RETRY, FailureType.system_error, "test retry message"
                )
            },
            max_retries=call_count,
        ),
        session=mocked_session,
    )

    requests_to_make = 1000
    for requests_count in range(requests_to_make):
        prepared_request = requests.PreparedRequest()
        returned_response = http_client._send_with_retry(prepared_request, request_kwargs={})
        assert returned_response == valid_response

    # for the number of requests_to_make if we didn't evict the requests we could see increase the value ~0.5 MB
    size_of_request_count_store = asizeof.asizeof(http_client._request_attempt_count)
    assert size_of_request_count_store < 250


def test_session_request_exception_raises_backoff_exception():
    error_handler = HttpStatusErrorHandler(
        logger=MagicMock(),
        error_mapping={
            requests.exceptions.RequestException: ErrorResolution(
                ResponseAction.RETRY, FailureType.system_error, "test retry message"
            )
        },
    )
    mocked_session = MagicMock(spec=requests.Session)
    mocked_session.send.side_effect = requests.RequestException
    http_client = HttpClient(
        name="test", logger=MagicMock(), error_handler=error_handler, session=mocked_session
    )
    prepared_request = requests.PreparedRequest()

    with pytest.raises(DefaultBackoffException):
        http_client._send(prepared_request, {})


def test_that_response_was_cached(requests_mock):
    cached_http_client = test_cache_http_client()

    assert isinstance(cached_http_client._session, CachedLimiterSession)

    cached_http_client._session.cache.clear()

    prepared_request = cached_http_client._create_prepared_request(
        http_method="GET", url="https://google.com/"
    )

    requests_mock.register_uri("GET", "https://google.com/", json='{"test": "response"}')

    cached_http_client._send(prepared_request, {})

    assert requests_mock.called
    requests_mock.reset_mock()

    second_response = cached_http_client._send(prepared_request, {})

    assert isinstance(second_response.request, CachedRequest)
    assert not requests_mock.called


def test_send_handles_response_action_given_session_send_raises_request_exception():
    error_resolution = ErrorResolution(
        ResponseAction.FAIL, FailureType.system_error, "test fail message"
    )

    custom_error_handler = HttpStatusErrorHandler(
        logger=MagicMock(), error_mapping={requests.RequestException: error_resolution}
    )

    mocked_session = MagicMock(spec=requests.Session)
    mocked_session.send.side_effect = requests.RequestException("network error")

    http_client = HttpClient(
        name="test", logger=MagicMock(), error_handler=custom_error_handler, session=mocked_session
    )
    prepared_request = requests.Request("GET", "https://example.com/records").prepare()

    with pytest.raises(AirbyteTracedException) as exc:
        http_client._send(prepared_request, {})
    assert (
        exc.value.internal_message
        == "'GET' request to 'https://example.com/records' failed with exception: 'network error'"
    )
    assert exc.value.message == error_resolution.error_message
    assert exc.value.failure_type == error_resolution.failure_type


@pytest.mark.parametrize(
    "body, suffix",
    [
        ("private raw error", ""),
        ('{"message":"quota exceeded","private":"private raw error"}', ", Error: quota exceeded"),
    ],
)
def test_backoff_default_message_only_quotes_parsed_json_detail(
    requests_mock, body: str, suffix: str
):
    url = "https://example.com/records"
    requests_mock.get(url, status_code=429, text=body)
    response = requests.get(url)
    error = DefaultBackoffException(request=response.request, response=response)
    assert str(error) == f"Request URL: {url}, Response Code: 429{suffix}"


def test_fail_uses_custom_xml_error_parser(requests_mock):
    class XmlErrorParser(ErrorMessageParser):
        def parse_response_error_message(self, response: requests.Response) -> str | None:
            return ElementTree.fromstring(response.content).findtext("Message")

    url = "https://example.com/records"
    body = "<Error><Message>Marketplace not authorised</Message></Error>"
    requests_mock.get(url, status_code=403, text=body, headers={"Content-Type": "application/xml"})
    handler = HttpStatusErrorHandler(
        logger=MagicMock(),
        error_mapping={403: ErrorResolution(ResponseAction.FAIL, FailureType.config_error, None)},
    )
    client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=handler,
        error_message_parser=XmlErrorParser(),
    )
    with pytest.raises(AirbyteTracedException, match="Marketplace not authorised") as exc:
        client.send_request("GET", url, {})
    assert exc.value.internal_message.endswith(
        f"Response body: <{len(body)} bytes of application/xml not shown>"
    )


@pytest.mark.usefixtures("mock_sleep")
def test_send_request_given_request_exception_and_retry_response_action_retries_and_returns_valid_response():
    mocked_session = MagicMock(spec=requests.Session)

    def update_response(*args, **kwargs):
        if mocked_session.send.call_count == call_count:
            return valid_response
        else:
            raise requests.RequestException()

    mocked_session.send.side_effect = update_response

    valid_response = MagicMock(spec=requests.Response)
    valid_response.status_code = 200
    valid_response.ok = True
    valid_response.headers = {}
    call_count = 2

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                408: ErrorResolution(
                    ResponseAction.RETRY, FailureType.system_error, "test retry message"
                )
            },
        ),
        session=mocked_session,
    )

    prepared_request = requests.PreparedRequest()

    returned_response = http_client._send_with_retry(prepared_request, request_kwargs={})

    assert http_client._session.send.call_count == call_count
    assert returned_response == valid_response


def test_disable_retries():
    class BackoffStrategy:
        def backoff_time(self, *args, **kwargs):
            return 0.001

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(logger=MagicMock()),
        backoff_strategy=BackoffStrategy(),
        disable_retries=True,
    )

    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 429
    mocked_response.headers = {}
    mocked_response.ok = False
    session_send = MagicMock(spec=requests.Session.send)
    session_send.return_value = mocked_response

    with patch.object(requests.Session, "send", return_value=mocked_response) as mocked_send:
        with pytest.raises(AirbyteTracedException) as e:
            http_client.send_request(
                http_method="get", url="https://test_base_url.com/v1/endpoint", request_kwargs={}
            )
        assert mocked_send.call_count == 1


@pytest.mark.usefixtures("mock_sleep")
def test_default_max_retries():
    class BackoffStrategy:
        def backoff_time(self, *args, **kwargs):
            return 0.001

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(logger=MagicMock()),
        backoff_strategy=BackoffStrategy(),
    )

    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 429
    mocked_response.headers = {}
    mocked_response.ok = False
    session_send = MagicMock(spec=requests.Session.send)
    session_send.return_value = mocked_response

    with patch.object(requests.Session, "send", return_value=mocked_response) as mocked_send:
        with pytest.raises(AirbyteTracedException) as e:
            http_client.send_request(
                http_method="get", url="https://test_base_url.com/v1/endpoint", request_kwargs={}
            )
        assert mocked_send.call_count == 6


@pytest.mark.usefixtures("mock_sleep")
def test_backoff_strategy_max_retries():
    class BackoffStrategy:
        def backoff_time(self, *args, **kwargs):
            return 0.001

    retries = 3

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(logger=MagicMock(), max_retries=retries),
        backoff_strategy=BackoffStrategy(),
    )

    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 429
    mocked_response.headers = {}
    mocked_response.ok = False
    session_send = MagicMock(spec=requests.Session.send)
    session_send.return_value = mocked_response

    with patch.object(requests.Session, "send", return_value=mocked_response) as mocked_send:
        with pytest.raises(AirbyteTracedException) as e:
            http_client.send_request(
                http_method="get", url="https://test_base_url.com/v1/endpoint", request_kwargs={}
            )
        assert mocked_send.call_count == retries + 1


@pytest.mark.usefixtures("mock_sleep")
def test_backoff_strategy_max_time():
    error_handler = HttpStatusErrorHandler(
        logger=MagicMock(),
        error_mapping={
            requests.RequestException: ErrorResolution(
                ResponseAction.RETRY, FailureType.system_error, "test retry message"
            )
        },
        max_retries=10,
        max_time=timedelta(seconds=2),
    )

    class BackoffStrategy:
        def backoff_time(self, *args, **kwargs):
            return 1

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=error_handler,
        backoff_strategy=BackoffStrategy(),
    )

    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 429
    mocked_response.headers = {}
    mocked_response.ok = False
    session_send = MagicMock(spec=requests.Session.send)
    session_send.return_value = mocked_response

    with patch.object(requests.Session, "send", return_value=mocked_response) as mocked_send:
        with pytest.raises(AirbyteTracedException) as e:
            http_client.send_request(
                http_method="get", url="https://test_base_url.com/v1/endpoint", request_kwargs={}
            )
        assert mocked_send.call_count == 2


@pytest.mark.usefixtures("mock_sleep")
def test_send_emit_stream_status_with_rate_limit_reason(capsys):
    class BackoffStrategy:
        def backoff_time(self, *args, **kwargs):
            return 0.001

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(logger=MagicMock()),
        backoff_strategy=BackoffStrategy(),
    )

    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 429
    mocked_response.headers = {}
    mocked_response.ok = False
    session_send = MagicMock(spec=requests.Session.send)
    session_send.return_value = mocked_response

    with patch.object(requests.Session, "send", return_value=mocked_response) as mocked_send:
        with pytest.raises(AirbyteTracedException) as e:
            http_client.send_request(
                http_method="get", url="https://test_base_url.com/v1/endpoint", request_kwargs={}
            )

        trace_messages = capsys.readouterr().out.split()
        assert len(trace_messages) == mocked_send.call_count


@pytest.mark.parametrize(
    "exit_on_rate_limit, expected_call_count, expected_error",
    [[True, 6, DefaultBackoffException], [False, 6, RateLimitBackoffException]],
)
@pytest.mark.usefixtures("mock_sleep")
def test_backoff_strategy_endless(
    exit_on_rate_limit: bool, expected_call_count: int, expected_error: Exception
):
    http_client = HttpClient(
        name="test", logger=MagicMock(), error_handler=HttpStatusErrorHandler(logger=MagicMock())
    )

    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 429
    mocked_response.headers = {}
    mocked_response.ok = False
    session_send = MagicMock(spec=requests.Session.send)
    session_send.return_value = mocked_response

    with patch.object(requests.Session, "send", return_value=mocked_response) as mocked_send:
        with pytest.raises(AirbyteTracedException) as e:
            http_client.send_request(
                http_method="get",
                url="https://test_base_url.com/v1/endpoint",
                request_kwargs={},
                exit_on_rate_limit=exit_on_rate_limit,
            )
        assert mocked_send.call_count == expected_call_count


def test_given_different_headers_then_response_is_not_cached(requests_mock):
    http_client = HttpClient(name="test", logger=MagicMock(), use_cache=True)
    first_request_headers = {"header_key": "first"}
    second_request_headers = {"header_key": "second"}
    requests_mock.register_uri(
        "GET",
        "https://google.com/",
        request_headers=first_request_headers,
        json={"test": "first response"},
    )
    requests_mock.register_uri(
        "GET",
        "https://google.com/",
        request_headers=second_request_headers,
        json={"test": "second response"},
    )

    http_client.send_request(
        "GET", "https://google.com/", headers=first_request_headers, request_kwargs={}
    )
    _, second_response = http_client.send_request(
        "GET", "https://google.com/", headers=second_request_headers, request_kwargs={}
    )

    assert second_response.json()["test"] == "second response"


def test_streaming_requests_can_opt_out_of_cache(requests_mock, tmp_path, monkeypatch):
    monkeypatch.setenv(ENV_REQUEST_CACHE_PATH, str(tmp_path))
    http_client = HttpClient(name="streaming", logger=MagicMock(), use_cache=True)
    url = "https://example.com/file"
    endpoint = requests_mock.get(url, [{"text": "first"}, {"text": "second"}, {"text": "third"}])

    def fetch(stream: bool) -> str:
        _, response = http_client.send_request(
            "GET", url, request_kwargs={"stream": stream}, bypass_cache=stream
        )
        with response:
            if stream:
                assert not response._content_consumed
            return response.text

    assert fetch(stream=True) == "first"
    assert fetch(stream=False) == "second"
    assert fetch(stream=True) == "third"
    assert fetch(stream=False) == "second"
    assert endpoint.call_count == 3


def test_cache_read_holds_the_lock_shared_by_every_cache(tmp_path, monkeypatch):
    monkeypatch.setenv(ENV_REQUEST_CACHE_PATH, str(tmp_path))
    first, second = (
        HttpClient(name=name, logger=MagicMock(), use_cache=True)._session.cache
        for name in ("first", "second")
    )
    assert first.responses._lock is second.responses._lock is second.redirects._lock

    responses = second.responses
    connection = responses._connection
    lock_owned_during_read = []

    class SpyCursor:
        def __init__(self, cursor):
            self.cursor = cursor

        def fetchone(self):
            lock_owned_during_read.append(responses._lock._is_owned())
            return self.cursor.fetchone()

        def close(self):
            lock_owned_during_read.append(responses._lock._is_owned())
            self.cursor.close()

    class SpyConnection:
        def execute(self, *args):
            lock_owned_during_read.append(responses._lock._is_owned())
            return SpyCursor(connection.execute(*args))

    with patch.object(responses, "_connection", SpyConnection()):
        assert responses.get("missing_key") is None

    assert lock_owned_during_read == [True, True, True]


@pytest.mark.parametrize("in_memory", [False, True], ids=["file", "in_memory"])
def test_concurrent_cached_sends_do_not_fail(requests_mock, tmp_path, monkeypatch, in_memory):
    if in_memory:
        monkeypatch.delenv(ENV_REQUEST_CACHE_PATH, raising=False)
    else:
        monkeypatch.setenv(ENV_REQUEST_CACHE_PATH, str(tmp_path))
    requests_mock.get(re.compile(r"https://api\.example\.com/.*"), json={"data": [1]})
    clients = [HttpClient(name="same", logger=MagicMock(), use_cache=True) for _ in range(2)]
    errors = []

    def send(thread_id: int) -> None:
        for i in range(50):
            # even requests cache a url of their own, odd ones read urls every thread caches
            path = str(i % 5) if i % 2 else f"{thread_id}/{i}"
            try:
                clients[thread_id % 2].send_request(
                    "GET", f"https://api.example.com/{path}", request_kwargs={}
                )
            except Exception as exception:
                errors.append(exception)

    threads = [threading.Thread(target=send, args=(thread_id,)) for thread_id in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []


def test_given_noproxy_for_another_url_when_send_request_then_do_not_break(requests_mock):
    http_client = HttpClient(name="test", logger=MagicMock(), use_cache=True)
    os.environ["no_proxy"] = "another.com"
    requests_mock.register_uri(
        "GET",
        "https://google.com/",
        json={"test": "a response"},
    )

    x = http_client.send_request("GET", "https://google.com/", request_kwargs={})

    assert x


@patch.dict("os.environ", {"REQUESTS_CA_BUNDLE": "/path/to/ca-bundle.crt"})
def test_send_request_respects_environment_variables():
    """Test that send_request respects REQUESTS_CA_BUNDLE environment variable."""
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
    )

    with patch.object(http_client, "_send_with_retry") as mock_send_with_retry:
        http_client.send_request(
            http_method="GET", url="https://api.example.com", request_kwargs={"timeout": 10}
        )

        passed_kwargs = mock_send_with_retry.call_args[1]["request_kwargs"]

        assert "verify" in passed_kwargs
        assert passed_kwargs["verify"] == "/path/to/ca-bundle.crt"


@pytest.mark.usefixtures("mock_sleep")
@pytest.mark.parametrize(
    "response_code, expected_failure_type, error_message, exception_class",
    [
        (400, FailureType.system_error, "test error message", UserDefinedBackoffException),
        (401, FailureType.config_error, "test error message", UserDefinedBackoffException),
        (403, FailureType.transient_error, "test error message", UserDefinedBackoffException),
        (400, FailureType.system_error, "test error message", DefaultBackoffException),
        (401, FailureType.config_error, "test error message", DefaultBackoffException),
        (403, FailureType.transient_error, "test error message", DefaultBackoffException),
        (400, FailureType.system_error, "test error message", RateLimitBackoffException),
        (401, FailureType.config_error, "test error message", RateLimitBackoffException),
        (403, FailureType.transient_error, "test error message", RateLimitBackoffException),
    ],
)
def test_send_with_retry_raises_airbyte_traced_exception_with_failure_type(
    response_code, expected_failure_type, error_message, exception_class, requests_mock
):
    if exception_class == UserDefinedBackoffException:

        class CustomBackoffStrategy:
            def backoff_time(self, response_or_exception, attempt_count):
                return 0.1

        backoff_strategy = CustomBackoffStrategy()
        response_action = ResponseAction.RETRY
    elif exception_class == RateLimitBackoffException:
        backoff_strategy = None
        response_action = ResponseAction.RATE_LIMITED
    else:
        backoff_strategy = None
        response_action = ResponseAction.RETRY

    error_mapping = {
        response_code: ErrorResolution(response_action, expected_failure_type, error_message),
    }

    http_client = HttpClient(
        name="test",
        logger=MagicMock(spec=logging.Logger),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(), error_mapping=error_mapping, max_retries=1
        ),
        backoff_strategy=backoff_strategy,
    )

    requests_mock.register_uri(
        "GET",
        "https://airbyte.io/",
        status_code=response_code,
        json={"error": error_message},
        headers={},
    )

    with pytest.raises(AirbyteTracedException) as e:
        http_client.send_request(http_method="get", url="https://airbyte.io/", request_kwargs={})
    assert e.value.failure_type == expected_failure_type


class MockOAuthAuthenticator:
    def __init__(self):
        self.access_token = "old_token"
        self._token_expiry_date = None
        self.refresh_called = False

    def refresh_and_set_access_token(self):
        self.refresh_called = True
        self.access_token = "new_refreshed_token"
        self._token_expiry_date = "2099-01-01T00:00:00Z"

    def __call__(self, request):
        request.headers["Authorization"] = f"Bearer {self.access_token}"
        return request


def test_refresh_token_then_retry_action_refreshes_oauth_token(mocker):
    mock_authenticator = MockOAuthAuthenticator()
    mocked_session = MagicMock(spec=requests.Session)
    mocked_session.auth = mock_authenticator

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                401: ErrorResolution(
                    ResponseAction.REFRESH_TOKEN_THEN_RETRY,
                    FailureType.transient_error,
                    "Token expired, refreshing",
                )
            },
        ),
        session=mocked_session,
    )

    prepared_request = requests.PreparedRequest()
    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 401
    mocked_response.headers = {}
    mocked_response.ok = False
    mocked_session.send.return_value = mocked_response

    with pytest.raises(DefaultBackoffException):
        http_client._send(prepared_request, {})

    assert mock_authenticator.refresh_called
    assert mock_authenticator.access_token == "new_refreshed_token"
    assert mock_authenticator._token_expiry_date == "2099-01-01T00:00:00Z"


def test_refresh_token_then_retry_action_without_oauth_authenticator_proceeds_with_retry(mocker):
    mocked_session = MagicMock(spec=requests.Session)
    mocked_session.auth = None

    mocked_logger = MagicMock()
    http_client = HttpClient(
        name="test",
        logger=mocked_logger,
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                401: ErrorResolution(
                    ResponseAction.REFRESH_TOKEN_THEN_RETRY,
                    FailureType.transient_error,
                    "Token expired, refreshing",
                )
            },
        ),
        session=mocked_session,
    )

    prepared_request = requests.PreparedRequest()
    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 401
    mocked_response.headers = {}
    mocked_response.ok = False
    mocked_session.send.return_value = mocked_response

    with pytest.raises(DefaultBackoffException):
        http_client._send(prepared_request, {})

    mocked_logger.warning.assert_called()


def test_refresh_token_then_retry_action_handles_refresh_failure_gracefully(mocker):
    class FailingOAuthAuthenticator:
        def __init__(self):
            self.access_token = "old_token"

        def refresh_and_set_access_token(self):
            raise Exception("Token refresh failed")

        def __call__(self, request):
            return request

    mock_authenticator = FailingOAuthAuthenticator()
    mocked_session = MagicMock(spec=requests.Session)
    mocked_session.auth = mock_authenticator

    mocked_logger = MagicMock()
    http_client = HttpClient(
        name="test",
        logger=mocked_logger,
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                401: ErrorResolution(
                    ResponseAction.REFRESH_TOKEN_THEN_RETRY,
                    FailureType.transient_error,
                    "Token expired, refreshing",
                )
            },
        ),
        session=mocked_session,
    )

    prepared_request = requests.PreparedRequest()
    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 401
    mocked_response.headers = {}
    mocked_response.ok = False
    mocked_session.send.return_value = mocked_response

    with pytest.raises(DefaultBackoffException):
        http_client._send(prepared_request, {})

    mocked_logger.warning.assert_called()


def test_refresh_token_then_retry_action_with_single_use_refresh_token_authenticator(mocker):
    from airbyte_cdk.sources.streams.http.requests_native_auth import (
        SingleUseRefreshTokenOauth2Authenticator,
    )

    mock_authenticator = MagicMock(spec=SingleUseRefreshTokenOauth2Authenticator)

    mocked_session = MagicMock(spec=requests.Session)
    mocked_session.auth = mock_authenticator

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                401: ErrorResolution(
                    ResponseAction.REFRESH_TOKEN_THEN_RETRY,
                    FailureType.transient_error,
                    "Token expired, refreshing",
                )
            },
        ),
        session=mocked_session,
    )

    prepared_request = requests.PreparedRequest()
    mocked_response = MagicMock(spec=requests.Response)
    mocked_response.status_code = 401
    mocked_response.headers = {}
    mocked_response.ok = False
    mocked_session.send.return_value = mocked_response

    with pytest.raises(DefaultBackoffException):
        http_client._send(prepared_request, {})

    mock_authenticator.refresh_and_set_access_token.assert_called_once()


@pytest.mark.usefixtures("mock_sleep")
def test_refresh_token_then_retry_action_retries_and_succeeds_after_token_refresh():
    mock_authenticator = MockOAuthAuthenticator()
    mocked_session = MagicMock(spec=requests.Session)
    mocked_session.auth = mock_authenticator

    valid_response = MagicMock(spec=requests.Response)
    valid_response.status_code = 200
    valid_response.ok = True
    valid_response.headers = {}

    call_count = 0

    def update_response(*args, **kwargs):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            retry_response = MagicMock(spec=requests.Response)
            retry_response.ok = False
            retry_response.status_code = 401
            retry_response.headers = {}
            return retry_response
        else:
            return valid_response

    mocked_session.send.side_effect = update_response

    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                401: ErrorResolution(
                    ResponseAction.REFRESH_TOKEN_THEN_RETRY,
                    FailureType.transient_error,
                    "Token expired, refreshing",
                )
            },
        ),
        session=mocked_session,
    )

    prepared_request = requests.PreparedRequest()
    returned_response = http_client._send_with_retry(prepared_request, request_kwargs={})

    assert mock_authenticator.refresh_called
    assert mock_authenticator.access_token == "new_refreshed_token"
    assert returned_response == valid_response
    assert call_count == 2


def _build_refresh_token_then_retry_http_client(authenticator=None):
    """An HttpClient backed by a real Oauth2Authenticator with a non-expired token, so the
    first request does not itself trigger a refresh and only REFRESH_TOKEN_THEN_RETRY does."""
    if authenticator is None:
        authenticator = Oauth2Authenticator(
            token_refresh_endpoint="https://example.com/oauth/token",
            client_id="client_id",
            client_secret="client_secret",
            refresh_token="refresh_token",
            token_expiry_date=ab_datetime_now() + timedelta(days=1),
            refresh_token_error_status_codes=(400,),
            refresh_token_error_key="error",
            refresh_token_error_values=("invalid_grant",),
        )
    http_client = HttpClient(
        name="test",
        logger=logging.getLogger("test"),
        authenticator=authenticator,
        error_handler=HttpStatusErrorHandler(
            logger=logging.getLogger("test"),
            max_retries=5,
            error_mapping={
                401: ErrorResolution(
                    ResponseAction.REFRESH_TOKEN_THEN_RETRY,
                    FailureType.transient_error,
                    "Token rejected; refresh and retry",
                )
            },
        ),
    )
    return http_client


def _request_count(requests_mock, url, method="GET"):
    return len([r for r in requests_mock.request_history if r.url == url and r.method == method])


@pytest.mark.usefixtures("mock_sleep")
def test_refresh_token_then_retry_refreshes_once_and_succeeds(requests_mock):
    requests_mock.get(
        "https://example.com/data",
        [{"status_code": 401}, {"status_code": 200, "json": {"data": "ok"}}],
    )
    requests_mock.post(
        "https://example.com/oauth/token",
        json={"access_token": "new", "expires_in": 3600},
    )
    http_client = _build_refresh_token_then_retry_http_client()

    _, response = http_client.send_request("GET", "https://example.com/data", request_kwargs={})

    assert response.status_code == 200
    assert _request_count(requests_mock, "https://example.com/oauth/token", "POST") == 1
    assert _request_count(requests_mock, "https://example.com/data") == 2
    second_request = [
        r for r in requests_mock.request_history if r.url == "https://example.com/data"
    ][1]
    assert second_request.headers["Authorization"] == "Bearer new"


def test_refresh_token_then_retry_fails_fast_when_refresh_is_rejected(requests_mock):
    requests_mock.get("https://example.com/data", status_code=401)
    requests_mock.post(
        "https://example.com/oauth/token",
        status_code=400,
        json={"error": "invalid_grant"},
    )
    http_client = _build_refresh_token_then_retry_http_client()

    with patch("time.sleep") as mocked_sleep:
        with pytest.raises(AirbyteTracedException) as exc_info:
            http_client.send_request("GET", "https://example.com/data", request_kwargs={})

    assert exc_info.value.failure_type == FailureType.config_error
    assert _request_count(requests_mock, "https://example.com/oauth/token", "POST") == 1
    assert _request_count(requests_mock, "https://example.com/data") == 1
    assert http_client._token_refresh_outcomes == {}
    mocked_sleep.assert_not_called()


@pytest.mark.usefixtures("mock_sleep")
def test_refresh_token_then_retry_does_not_refresh_twice_for_the_same_request(requests_mock):
    requests_mock.get("https://example.com/data", status_code=401)
    requests_mock.post(
        "https://example.com/oauth/token",
        json={"access_token": "new", "expires_in": 3600},
    )
    http_client = _build_refresh_token_then_retry_http_client()

    with pytest.raises(AirbyteTracedException) as exc_info:
        http_client.send_request("GET", "https://example.com/data", request_kwargs={})

    assert exc_info.value.failure_type == FailureType.config_error
    assert exc_info.value.message == "Refreshed OAuth access token is rejected by the API."
    assert "Token rejected; refresh and retry" in exc_info.value.internal_message
    assert _request_count(requests_mock, "https://example.com/oauth/token", "POST") == 1
    assert _request_count(requests_mock, "https://example.com/data") == 2
    assert http_client._token_refresh_outcomes == {}


def test_refresh_token_then_retry_reports_transient_error_when_refresh_fails_transiently(
    requests_mock, mocker
):
    requests_mock.get("https://example.com/data", status_code=401)
    requests_mock.post(
        "https://example.com/oauth/token",
        exc=requests.exceptions.ConnectionError("token endpoint unreachable"),
    )
    http_client = _build_refresh_token_then_retry_http_client()

    mocker.patch("time.sleep")
    with pytest.raises(AirbyteTracedException) as exc_info:
        http_client.send_request("GET", "https://example.com/data", request_kwargs={})

    assert exc_info.value.failure_type == FailureType.transient_error
    assert (
        exc_info.value.message
        == "API rejects the current OAuth access token and the token refresh failed."
    )
    # The token endpoint itself is retried by the backoff decorator on _make_handled_request.
    assert _request_count(requests_mock, "https://example.com/oauth/token", "POST") > 1
    assert _request_count(requests_mock, "https://example.com/data") == 2


@pytest.mark.usefixtures("mock_sleep")
def test_refresh_token_then_retry_refresh_rejected_outside_configured_errors(requests_mock):
    requests_mock.get("https://example.com/data", status_code=401)
    requests_mock.post(
        "https://example.com/oauth/token",
        status_code=401,
        json={"error": "invalid_client"},
    )
    http_client = _build_refresh_token_then_retry_http_client()

    with pytest.raises(AirbyteTracedException) as exc_info:
        http_client.send_request("GET", "https://example.com/data", request_kwargs={})

    assert exc_info.value.failure_type == FailureType.config_error
    assert (
        exc_info.value.message == "OAuth token refresh request is rejected by the token endpoint."
    )
    assert "401" in exc_info.value.internal_message
    assert _request_count(requests_mock, "https://example.com/oauth/token", "POST") == 1
    assert _request_count(requests_mock, "https://example.com/data") == 1
    assert http_client._token_refresh_outcomes == {}


def test_refresh_token_then_retry_token_endpoint_5xx_stays_transient(requests_mock, mocker):
    """A 5xx from the token endpoint is a transient refresh failure, not a credential
    rejection: the refresh is not retried here (the endpoint's own backoff decorator
    handles that) and the request stays on the warn-and-retry path."""
    requests_mock.get("https://example.com/data", status_code=401)
    http_client = _build_refresh_token_then_retry_http_client()

    token_response = requests.Response()
    token_response.status_code = 503
    token_response.url = "https://example.com/oauth/token"
    refresh_error = DefaultBackoffException(
        request=requests.Request(method="POST", url="https://example.com/oauth/token").prepare(),
        response=token_response,
        failure_type=FailureType.transient_error,
    )
    mocker.patch.object(Oauth2Authenticator, "_make_handled_request", side_effect=refresh_error)
    mocker.patch("time.sleep")

    with pytest.raises(AirbyteTracedException) as exc_info:
        http_client.send_request("GET", "https://example.com/data", request_kwargs={})

    assert exc_info.value.failure_type == FailureType.transient_error
    assert (
        exc_info.value.message
        == "API rejects the current OAuth access token and the token refresh failed."
    )
    assert _request_count(requests_mock, "https://example.com/data") == 2


@pytest.mark.usefixtures("mock_sleep")
def test_refresh_token_then_retry_skips_refresh_when_token_already_replaced(requests_mock):
    http_client = _build_refresh_token_then_retry_http_client()
    authenticator = http_client._session.auth

    def expire_token(request, context):
        authenticator.access_token = "new"
        context.status_code = 401
        return json.dumps({})

    requests_mock.get(
        "https://example.com/data",
        [{"text": expire_token}, {"status_code": 200, "json": {"data": "ok"}}],
    )

    with patch.object(authenticator, "refresh_and_set_access_token") as refresh_spy:
        _, response = http_client.send_request("GET", "https://example.com/data", request_kwargs={})

    assert response.status_code == 200
    refresh_spy.assert_not_called()
    assert _request_count(requests_mock, "https://example.com/oauth/token", "POST") == 0
    assert _request_count(requests_mock, "https://example.com/data") == 2
    second_request = [
        r for r in requests_mock.request_history if r.url == "https://example.com/data"
    ][1]
    assert second_request.headers["Authorization"] == "Bearer new"
    assert http_client._token_refresh_outcomes == {}


@pytest.mark.usefixtures("mock_sleep")
def test_refresh_token_then_retry_with_declarative_oauth_authenticator(requests_mock):
    authenticator = DeclarativeOauth2Authenticator(
        token_refresh_endpoint="https://example.com/oauth/token",
        client_id="client_id",
        client_secret="client_secret",
        refresh_token="refresh_token",
        config={},
        parameters={},
        access_token_value="old",
        token_expiry_date=(ab_datetime_now() + timedelta(days=1)).isoformat(),
        refresh_token_error_status_codes=(400,),
        refresh_token_error_key="error",
        refresh_token_error_values=("invalid_grant",),
    )
    http_client = _build_refresh_token_then_retry_http_client(authenticator=authenticator)

    requests_mock.get(
        "https://example.com/data",
        [{"status_code": 401}, {"status_code": 200, "json": {"data": "ok"}}],
    )
    requests_mock.post(
        "https://example.com/oauth/token",
        json={"access_token": "new", "expires_in": 3600},
    )

    _, response = http_client.send_request("GET", "https://example.com/data", request_kwargs={})

    assert response.status_code == 200
    assert response.json() == {"data": "ok"}
    assert _request_count(requests_mock, "https://example.com/oauth/token", "POST") == 1
    assert _request_count(requests_mock, "https://example.com/data") == 2


@pytest.mark.usefixtures("mock_sleep")
def test_refresh_token_then_retry_state_is_evicted_after_success(requests_mock):
    requests_mock.get(
        "https://example.com/data",
        [{"status_code": 401}, {"status_code": 200, "json": {"data": "ok"}}],
    )
    requests_mock.get(
        "https://example.com/other",
        [{"status_code": 401}, {"status_code": 200, "json": {"data": "ok"}}],
    )
    requests_mock.post(
        "https://example.com/oauth/token",
        json={"access_token": "new", "expires_in": 3600},
    )
    http_client = _build_refresh_token_then_retry_http_client()

    _, response = http_client.send_request("GET", "https://example.com/data", request_kwargs={})
    assert response.status_code == 200
    assert http_client._token_refresh_outcomes == {}
    # A different URL for the second request: PreparedRequest instances are keyed by
    # identity, but a distinct URL also keeps the two request histories easy to count.
    _, second_response = http_client.send_request(
        "GET", "https://example.com/other", request_kwargs={}
    )
    assert second_response.status_code == 200

    assert _request_count(requests_mock, "https://example.com/oauth/token", "POST") == 2


class _RecordingAuthenticator(TokenAuthenticator):
    """An authenticator that tracks quota state and wants to see responses."""

    def __init__(self):
        super().__init__(token="token")
        self.seen = []

    def update_from_response(self, request, response):
        self.seen.append(response.status_code)


def test_authenticator_receives_every_response(requests_mock):
    """A quota-tracking authenticator only ever sees requests, so `HttpClient` hands it the
    responses too. Every attempt counts, including the retried ones."""
    authenticator = _RecordingAuthenticator()
    http_client = HttpClient(
        name="test",
        logger=logging.getLogger("test"),
        authenticator=authenticator,
        error_handler=HttpStatusErrorHandler(logger=logging.getLogger("test"), max_retries=1),
    )
    requests_mock.get(
        "https://example.com/",
        [{"status_code": 500}, {"status_code": 200}],
    )

    with patch("time.sleep"):
        http_client.send_request(http_method="GET", url="https://example.com/", request_kwargs={})

    assert authenticator.seen == [500, 200]


def test_authenticator_without_update_hook_is_left_alone(requests_mock):
    """Duck typed, so authenticators that don't track quota are untouched."""
    http_client = HttpClient(
        name="test",
        logger=logging.getLogger("test"),
        authenticator=TokenAuthenticator(token="token"),
    )
    requests_mock.get("https://example.com/", status_code=200)

    _, response = http_client.send_request(
        http_method="GET", url="https://example.com/", request_kwargs={}
    )

    assert response.status_code == 200


def test_authenticator_update_failure_does_not_break_the_request(requests_mock):
    """Quota bookkeeping is best-effort; it must never turn a good response into a failure."""

    class _BrokenAuthenticator(TokenAuthenticator):
        def update_from_response(self, request, response):
            raise ValueError("boom")

    http_client = HttpClient(
        name="test",
        logger=logging.getLogger("test"),
        authenticator=_BrokenAuthenticator(token="token"),
    )
    requests_mock.get("https://example.com/", status_code=200, json={"ok": True})

    _, response = http_client.send_request(
        http_method="GET", url="https://example.com/", request_kwargs={}
    )

    assert response.json() == {"ok": True}


def test_rate_limited_token_rotates_on_the_retry_end_to_end(requests_mock):
    """End-to-end: a rate-limited response zeroes that token's pool and the retry goes out on
    another token.

    This depends on `_send` re-signing the request on every attempt past the first. Nothing else
    covers that line, so a refactor could silently drop rotation-on-retry and leave the sync
    hammering a token the server has already rejected.

    The 30-minute reset in the response is deliberately far away: the assertion on `sleeps` is
    that it is *not* waited out, because the authenticator reports another token with quota.
    """
    from airbyte_cdk.sources.declarative.auth.rate_limited_multiple_token import (
        RateLimitedMultipleTokenAuthenticator,
        TokenQuota,
    )
    from airbyte_cdk.sources.declarative.requesters.error_handlers import DefaultErrorHandler
    from airbyte_cdk.sources.declarative.requesters.error_handlers.backoff_strategies import (
        WaitUntilTimeFromHeaderBackoffStrategy,
    )

    quota_status_url = "https://api.example.com/rate_limit"
    reset = int(time.time()) + 1800
    requests_mock.get(
        quota_status_url,
        json={"resources": {"core": {"remaining": 5000, "reset": reset, "limit": 5000}}},
    )
    authenticator = RateLimitedMultipleTokenAuthenticator(
        tokens=["token_1", "token_2"],
        quotas=[
            TokenQuota(
                name="rest",
                remaining_path=["resources", "core", "remaining"],
                reset_path=["resources", "core", "reset"],
                limit_path=["resources", "core", "limit"],
                remaining_header="X-RateLimit-Remaining",
                reset_header="X-RateLimit-Reset",
                exhaustion_status_codes=[429],
            )
        ],
        quota_status_url=quota_status_url,
        auth_method="token",
    )

    tokens_used = []

    def respond(request, context):
        token = request.headers["Authorization"].split()[-1]
        tokens_used.append(token)
        if token == "token_1":
            context.status_code = 429
            context.headers = {"X-RateLimit-Reset": str(reset), "X-RateLimit-Remaining": "0"}
            return "{}"
        context.status_code = 200
        context.headers = {}
        return "{}"

    requests_mock.get("https://api.example.com/data", text=respond)
    # The backoff strategies must be on the client: that is what `_handle_error_resolution`
    # consults. Passing them only to the error handler falls through to a 1s default and hides
    # the real wait.
    http_client = HttpClient(
        name="test",
        logger=logging.getLogger("test"),
        authenticator=authenticator,
        error_handler=DefaultErrorHandler(config={}, parameters={}),
        backoff_strategy=[
            WaitUntilTimeFromHeaderBackoffStrategy(
                header="X-RateLimit-Reset", config={}, parameters={}
            )
        ],
    )

    sleeps = []
    with patch("time.sleep", side_effect=lambda seconds: sleeps.append(seconds)):
        _, response = http_client.send_request(
            http_method="GET", url="https://api.example.com/data", request_kwargs={}
        )

    assert response.status_code == 200
    assert tokens_used == ["token_1", "token_2"]
    assert authenticator._states["token_1"]["rest"].remaining == 0
    # The 1800s reset is skipped: a token with quota was available the whole time.
    assert max(sleeps) < 5, f"expected a prompt retry, slept {sleeps}"

    tokens_used.clear()
    with patch("time.sleep", side_effect=lambda seconds: sleeps.append(seconds)):
        http_client.send_request(
            http_method="GET", url="https://api.example.com/data", request_kwargs={}
        )
    assert tokens_used == ["token_2"]  # the spent token is not tried again


class _SpareTokenAuthenticator(TokenAuthenticator):
    """Reports a spare credential without tracking any quota."""

    def __init__(self, has_spare=True):
        super().__init__(token="token")
        self.has_spare = has_spare

    def has_alternative_token(self, request):
        return self.has_spare


def _rate_limited_client(authenticator, backoff_seconds=1800, backoff_strategy=None):
    return HttpClient(
        name="test",
        logger=logging.getLogger("test"),
        authenticator=authenticator,
        error_handler=HttpStatusErrorHandler(
            logger=logging.getLogger("test"),
            error_mapping={
                429: ErrorResolution(
                    response_action=ResponseAction.RATE_LIMITED,
                    failure_type=FailureType.transient_error,
                    error_message="rate limited",
                ),
                500: ErrorResolution(
                    response_action=ResponseAction.RETRY,
                    failure_type=FailureType.transient_error,
                    error_message="server error",
                ),
            },
            max_retries=1,
        ),
        backoff_strategy=backoff_strategy or _ConstantBackoffStrategy(backoff_seconds),
    )


class _ConstantBackoffStrategy(BackoffStrategy):
    def __init__(self, seconds):
        self.seconds = seconds

    def backoff_time(self, *args, **kwargs):
        return self.seconds


def test_rate_limit_wait_is_skipped_when_another_credential_is_available(requests_mock):
    """The backoff is computed from the rejected credential's response, so it cannot know a
    spare one is idle. The client asks before sleeping."""
    requests_mock.get("https://example.com/", [{"status_code": 429}, {"status_code": 200}])
    client = _rate_limited_client(_SpareTokenAuthenticator(has_spare=True))

    sleeps = []
    with patch("time.sleep", side_effect=lambda seconds: sleeps.append(seconds)):
        _, response = client.send_request(
            http_method="GET", url="https://example.com/", request_kwargs={}
        )

    assert response.status_code == 200
    assert max(sleeps) < 5, f"expected a prompt retry, slept {sleeps}"


def test_rate_limit_wait_is_paid_when_no_other_credential_is_available(requests_mock):
    requests_mock.get("https://example.com/", [{"status_code": 429}, {"status_code": 200}])
    client = _rate_limited_client(_SpareTokenAuthenticator(has_spare=False))

    sleeps = []
    with patch("time.sleep", side_effect=lambda seconds: sleeps.append(seconds)):
        client.send_request(http_method="GET", url="https://example.com/", request_kwargs={})

    assert max(sleeps) > 1000, f"the full rate-limit wait should stand, slept {sleeps}"


class _RefusingBackoffStrategy(BackoffStrategy):
    """A strategy that refuses to wait, the way `max_waiting_time_in_seconds` does."""

    def backoff_time(self, *args, **kwargs):
        raise AirbyteTracedException(
            internal_message="wait longer than allowed",
            message="The rate limit wait time is longer than the connector is allowed to wait.",
            failure_type=FailureType.transient_error,
        )


def test_rotation_is_preferred_over_a_strategy_that_refuses_to_wait(requests_mock):
    """A capped strategy raises rather than returning a number. Rotation has to be decided
    before it runs, or a bound on waiting silently becomes a bound on the sync: the retry the
    spare credential could serve in 0.1s never happens."""
    requests_mock.get("https://example.com/", [{"status_code": 429}, {"status_code": 200}])
    client = _rate_limited_client(
        _SpareTokenAuthenticator(has_spare=True), backoff_strategy=_RefusingBackoffStrategy()
    )

    sleeps = []
    with patch("time.sleep", side_effect=lambda seconds: sleeps.append(seconds)):
        _, response = client.send_request(
            http_method="GET", url="https://example.com/", request_kwargs={}
        )

    assert response.status_code == 200
    assert max(sleeps) < 5, f"expected a prompt retry on the spare credential, slept {sleeps}"


def test_a_refusing_strategy_still_ends_the_stream_without_a_spare_credential(requests_mock):
    """The cap must keep working when rotation is not an option — that is what it is for."""
    requests_mock.get("https://example.com/", [{"status_code": 429}, {"status_code": 200}])
    client = _rate_limited_client(
        _SpareTokenAuthenticator(has_spare=False), backoff_strategy=_RefusingBackoffStrategy()
    )

    with pytest.raises(AirbyteTracedException, match="longer than the connector is allowed"):
        client.send_request(http_method="GET", url="https://example.com/", request_kwargs={})


def test_rotation_is_preferred_over_the_real_capped_strategy(requests_mock):
    """The stub tests above pin the client's contract — a strategy may raise. This one pins the
    integration that actually regressed: the real `WaitUntilTimeFromHeaderBackoffStrategy` with a
    cap it cannot honour. Without it, a change making the cap return instead of raise would leave
    both stub tests green while the bug came back."""
    from airbyte_cdk.sources.declarative.requesters.error_handlers.backoff_strategies import (
        WaitUntilTimeFromHeaderBackoffStrategy,
    )

    reset = int(time.time()) + 3600
    requests_mock.get(
        "https://example.com/",
        [
            {"status_code": 429, "headers": {"X-RateLimit-Reset": str(reset)}},
            {"status_code": 200},
        ],
    )
    client = _rate_limited_client(
        _SpareTokenAuthenticator(has_spare=True),
        # A cap far below the hour the response asks for: the strategy would refuse the wait.
        backoff_strategy=WaitUntilTimeFromHeaderBackoffStrategy(
            header="X-RateLimit-Reset",
            parameters={},
            config={},
            max_waiting_time_in_seconds=60,
        ),
    )

    sleeps = []
    with patch("time.sleep", side_effect=lambda seconds: sleeps.append(seconds)):
        _, response = client.send_request(
            http_method="GET", url="https://example.com/", request_kwargs={}
        )

    assert response.status_code == 200
    assert max(sleeps) < 5, f"expected a prompt retry on the spare credential, slept {sleeps}"


class _NoWaitBackoffStrategy(BackoffStrategy):
    """Returns no wait at all, as a strategy does when the response carries no timing header."""

    def __init__(self):
        self.calls = 0

    def backoff_time(self, *args, **kwargs):
        self.calls += 1
        return None


def test_rotation_also_covers_a_rate_limit_with_no_computed_wait(requests_mock):
    """Deciding rotation first widens it to rate limits that produce no backoff at all, where the
    old order fell through to the default exponential retry. Intended — the retry goes out on a
    credential with quota — but it is a behaviour change, so it is pinned rather than implied."""
    requests_mock.get("https://example.com/", [{"status_code": 429}, {"status_code": 200}])
    strategy = _NoWaitBackoffStrategy()
    client = _rate_limited_client(
        _SpareTokenAuthenticator(has_spare=True), backoff_strategy=strategy
    )

    sleeps = []
    with patch("time.sleep", side_effect=lambda seconds: sleeps.append(seconds)):
        _, response = client.send_request(
            http_method="GET", url="https://example.com/", request_kwargs={}
        )

    assert response.status_code == 200
    assert strategy.calls == 0, "the strategies are skipped entirely on the rotation path"
    assert max(sleeps) < 5, f"expected the rotation retry, slept {sleeps}"


def test_non_rate_limit_retry_is_not_shortened_by_a_spare_credential(requests_mock):
    """A 500 has nothing to do with credentials; its backoff must be left alone."""
    requests_mock.get("https://example.com/", [{"status_code": 500}, {"status_code": 200}])
    client = _rate_limited_client(_SpareTokenAuthenticator(has_spare=True))

    sleeps = []
    with patch("time.sleep", side_effect=lambda seconds: sleeps.append(seconds)):
        client.send_request(http_method="GET", url="https://example.com/", request_kwargs={})

    assert max(sleeps) > 1000, f"a server-error backoff should stand, slept {sleeps}"


def test_authenticator_without_alternative_token_hook_pays_the_full_wait(requests_mock):
    requests_mock.get("https://example.com/", [{"status_code": 429}, {"status_code": 200}])
    client = _rate_limited_client(TokenAuthenticator(token="token"))

    sleeps = []
    with patch("time.sleep", side_effect=lambda seconds: sleeps.append(seconds)):
        client.send_request(http_method="GET", url="https://example.com/", request_kwargs={})

    assert max(sleeps) > 1000


def test_deprecated_alias_message_representation_airbyte_traced_errors_is_importable():
    """Verify that the deprecated alias still resolves to AirbyteTracedException."""
    assert MessageRepresentationAirbyteTracedErrors is AirbyteTracedException


def test_deprecated_alias_is_catchable_as_airbyte_traced_exception():
    """Verify that exceptions raised as the alias can be caught as AirbyteTracedException."""
    with pytest.raises(AirbyteTracedException):
        raise MessageRepresentationAirbyteTracedErrors(
            internal_message="test",
            message="test user message",
        )


def test_send_raises_page_size_reduction_required_exception_with_reduce_page_size_response_action():
    mocked_session = MagicMock(spec=requests.Session)
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                502: ErrorResolution(
                    ResponseAction.REDUCE_PAGE_SIZE,
                    FailureType.transient_error,
                    "test reduce page size message",
                )
            },
        ),
        session=mocked_session,
    )
    mocked_response = requests.Response()
    mocked_response.status_code = 502
    mocked_session.send.return_value = mocked_response

    # the retriever is responsible for retrying with a smaller page, so the backoff handlers must not retry
    with pytest.raises(PageSizeReductionRequiredException) as exception:
        http_client.send_request(http_method="get", url="https://airbyte.io", request_kwargs={})

    assert http_client._session.send.call_count == 1
    # the error handler's own error_message has no other outlet, so it must reach the internal message. The
    # stream is also called "test", so this asserts the mapping's text rather than any occurrence of "test".
    assert "test reduce page size message" in exception.value.internal_message
    # the exception is raised on every reduction, including the ones a correctly configured connector makes,
    # so its message must describe the event rather than accuse the connector of a bug
    assert "should be reported" not in exception.value.message
    assert exception.value.message == (
        "The API rejected a page of stream test and asked the connector for a smaller one: "
        "test reduce page size message"
    )
    # a retriever that cannot re-issue the page never retries it, so a job-level retry cannot help
    assert exception.value.failure_type == FailureType.config_error


def test_given_reduce_page_size_action_then_log_the_response_as_an_auxiliary_request():
    """
    The Connector Builder builds one page per non-auxiliary HTTP log and bounds a slice by the number of those
    pages. A response resolving to REDUCE_PAGE_SIZE never becomes a page - the retriever re-issues it - so
    counting it would report "limit reached" on a read that only retried.
    """
    message_repository = InMemoryMessageRepository(Level.DEBUG)
    mocked_session = MagicMock(spec=requests.Session)
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                502: ErrorResolution(
                    ResponseAction.REDUCE_PAGE_SIZE,
                    FailureType.transient_error,
                    "test reduce page size message",
                )
            },
        ),
        session=mocked_session,
        message_repository=message_repository,
    )
    mocked_response = requests.Response()
    mocked_response.status_code = 502
    mocked_response.request = requests.Request(method="GET", url="https://airbyte.io").prepare()
    mocked_session.send.return_value = mocked_response

    with pytest.raises(PageSizeReductionRequiredException):
        http_client.send_request(
            http_method="get",
            url="https://airbyte.io",
            request_kwargs={},
            log_formatter=lambda response: format_http_message(
                response, "a title", "a description", "test"
            ),
        )

    logged = [json.loads(message.log.message) for message in message_repository.consume_queue()]
    assert [entry["http"]["is_auxiliary"] for entry in logged] == [True]
    # The Builder labels its auxiliary panel from these two, and the formatter filled them with the wording of
    # an ordinary page, so a rejected request would otherwise be indistinguishable from a successful fetch.
    assert logged[0]["http"]["title"] == (
        "Stream 'test' page rejected, retrying with a smaller page size"
    )
    assert "no records" in logged[0]["http"]["description"]


def test_given_no_reduce_page_size_action_then_log_the_response_as_a_page():
    message_repository = InMemoryMessageRepository(Level.DEBUG)
    mocked_session = MagicMock(spec=requests.Session)
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(logger=MagicMock()),
        session=mocked_session,
        message_repository=message_repository,
    )
    mocked_response = requests.Response()
    mocked_response.status_code = 200
    mocked_response.request = requests.Request(method="GET", url="https://airbyte.io").prepare()
    mocked_session.send.return_value = mocked_response

    http_client.send_request(
        http_method="get",
        url="https://airbyte.io",
        request_kwargs={},
        log_formatter=lambda response: format_http_message(
            response, "a title", "a description", "test"
        ),
    )

    logged = [json.loads(message.log.message) for message in message_repository.consume_queue()]
    assert [entry["http"].get("is_auxiliary") for entry in logged] == [None]


def test_send_raises_request_window_splitting_required_exception_with_split_request_window_response_action():
    mocked_session = MagicMock(spec=requests.Session)
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                400: ErrorResolution(
                    ResponseAction.SPLIT_REQUEST_WINDOW,
                    FailureType.config_error,
                    "test reduce request window message",
                )
            },
        ),
        session=mocked_session,
    )
    mocked_response = requests.Response()
    mocked_response.status_code = 400
    mocked_session.send.return_value = mocked_response

    # the retriever is responsible for reducing and re-reading the window, so the backoff handlers must not retry
    with pytest.raises(RequestWindowSplitRequiredException) as exception:
        http_client.send_request(http_method="get", url="https://airbyte.io", request_kwargs={})

    assert http_client._session.send.call_count == 1
    assert "test reduce request window message" in exception.value.internal_message
    assert exception.value.message == (
        "The API rejected the current request window of stream test and requires a smaller one: "
        "test reduce request window message"
    )
    # the classifying error's own failure_type is preserved rather than defaulting to config_error
    assert exception.value.failure_type == FailureType.config_error


def test_given_no_classified_failure_type_when_split_request_window_then_default_to_config_error():
    mocked_session = MagicMock(spec=requests.Session)
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={400: ErrorResolution(ResponseAction.SPLIT_REQUEST_WINDOW, None, None)},
        ),
        session=mocked_session,
    )
    mocked_response = requests.Response()
    mocked_response.status_code = 400
    mocked_session.send.return_value = mocked_response

    with pytest.raises(RequestWindowSplitRequiredException) as exception:
        http_client.send_request(http_method="get", url="https://airbyte.io", request_kwargs={})

    assert exception.value.failure_type == FailureType.config_error


def test_given_split_request_window_action_then_log_the_response_as_an_auxiliary_request():
    """
    Mirrors test_given_reduce_page_size_action_then_log_the_response_as_an_auxiliary_request: a response
    resolving to SPLIT_REQUEST_WINDOW never becomes a page either - the retriever splits the window and
    re-reads it - so it must not count against the Connector Builder's per-slice page limit.
    """
    message_repository = InMemoryMessageRepository(Level.DEBUG)
    mocked_session = MagicMock(spec=requests.Session)
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        error_handler=HttpStatusErrorHandler(
            logger=MagicMock(),
            error_mapping={
                400: ErrorResolution(
                    ResponseAction.SPLIT_REQUEST_WINDOW,
                    FailureType.config_error,
                    "test reduce request window message",
                )
            },
        ),
        session=mocked_session,
        message_repository=message_repository,
    )
    mocked_response = requests.Response()
    mocked_response.status_code = 400
    mocked_response.request = requests.Request(method="GET", url="https://airbyte.io").prepare()
    mocked_session.send.return_value = mocked_response

    with pytest.raises(RequestWindowSplitRequiredException):
        http_client.send_request(
            http_method="get",
            url="https://airbyte.io",
            request_kwargs={},
            log_formatter=lambda response: format_http_message(
                response, "a title", "a description", "test"
            ),
        )

    logged = [json.loads(message.log.message) for message in message_repository.consume_queue()]
    assert [entry["http"]["is_auxiliary"] for entry in logged] == [True]
    assert logged[0]["http"]["title"] == (
        "Stream 'test' request window rejected, retrying with a smaller window"
    )
    assert "no records" in logged[0]["http"]["description"]


@pytest.mark.parametrize("use_cache", [True, False])
def test_default_session_mounts_plain_http_adapter(use_cache):
    http_client = HttpClient(name="test", logger=MagicMock(), use_cache=use_cache)

    assert type(http_client._session.adapters["https://"]) is requests.adapters.HTTPAdapter
    assert not isinstance(http_client._session.adapters["http://"], TcpKeepaliveHTTPAdapter)
    assert type(http_client._session.adapters["http://"]) is requests.adapters.HTTPAdapter
    assert http_client._session.adapters["https://"]._pool_connections == MAX_CONNECTION_POOL_SIZE
    assert http_client._session.adapters["https://"]._pool_maxsize == MAX_CONNECTION_POOL_SIZE


@pytest.mark.parametrize("use_cache", [True, False])
def test_opted_in_session_mounts_tcp_keepalive_adapter(use_cache):
    http_client = HttpClient(
        name="test", logger=MagicMock(), use_cache=use_cache, use_tcp_keepalive=True
    )

    for prefix in ("https://", "http://"):
        adapter = http_client._session.adapters[prefix]
        assert isinstance(adapter, TcpKeepaliveHTTPAdapter)
        assert adapter._pool_connections == MAX_CONNECTION_POOL_SIZE
        assert adapter._pool_maxsize == MAX_CONNECTION_POOL_SIZE


def test_passed_in_session_is_not_modified_even_with_tcp_keepalive():
    mocked_session = MagicMock(spec=requests.Session)
    HttpClient(
        name="test",
        logger=MagicMock(),
        session=mocked_session,
        use_tcp_keepalive=True,
    )

    mocked_session.mount.assert_not_called()


def _session_with_200():
    mocked_session = MagicMock(spec=requests.Session)
    mocked_response = requests.Response()
    mocked_response.status_code = 200
    mocked_session.send.return_value = mocked_response
    return mocked_session


def test_no_timeout_kwarg_by_default():
    mocked_session = _session_with_200()
    http_client = HttpClient(name="test", logger=MagicMock(), session=mocked_session)

    http_client.send_request(http_method="get", url="https://airbyte.io", request_kwargs={})

    assert "timeout" not in mocked_session.send.call_args.kwargs


def test_request_timeout_is_passed_to_session_send():
    mocked_session = _session_with_200()
    http_client = HttpClient(
        name="test", logger=MagicMock(), session=mocked_session, request_timeout=(5, 10)
    )

    http_client.send_request(http_method="get", url="https://airbyte.io", request_kwargs={})

    assert mocked_session.send.call_args.kwargs["timeout"] == (5, 10)


def test_explicit_timeout_in_request_kwargs_wins():
    mocked_session = _session_with_200()
    http_client = HttpClient(
        name="test", logger=MagicMock(), session=mocked_session, request_timeout=(5, 10)
    )

    http_client.send_request(
        http_method="get",
        url="https://airbyte.io",
        request_kwargs={"timeout": 1},
    )

    assert mocked_session.send.call_args.kwargs["timeout"] == 1


def test_read_timeout_is_retried_then_raises():
    attempts = []

    class SlowHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            attempts.append(1)
            time.sleep(2)
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), SlowHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        http_client = HttpClient(
            name="test",
            logger=MagicMock(),
            error_handler=HttpStatusErrorHandler(logger=MagicMock(), max_retries=1),
            request_timeout=(1, 0.5),
        )
        with pytest.raises(AirbyteTracedException):
            http_client.send_request(
                http_method="get",
                url=f"http://127.0.0.1:{server.server_port}/",
                request_kwargs={},
            )
        assert len(attempts) == 2
    finally:
        server.shutdown()
        server.server_close()


def test_deadline_caps_timeout_when_none_is_configured():
    mocked_session = _session_with_200()
    http_client = HttpClient(
        name="test", logger=MagicMock(), session=mocked_session, deadline=time.monotonic() + 30
    )

    http_client.send_request(http_method="get", url="https://airbyte.io", request_kwargs={})

    connect_timeout, read_timeout = mocked_session.send.call_args.kwargs["timeout"]
    assert 0 < connect_timeout
    assert 0 < read_timeout
    assert connect_timeout + read_timeout <= 30


def test_deadline_keeps_shorter_configured_timeout():
    mocked_session = _session_with_200()
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        session=mocked_session,
        request_timeout=(5, None),
        deadline=time.monotonic() + 30,
    )

    http_client.send_request(http_method="get", url="https://airbyte.io", request_kwargs={})

    connect_timeout, read_timeout = mocked_session.send.call_args.kwargs["timeout"]
    assert connect_timeout == 5
    assert 20 < read_timeout <= 25


@pytest.mark.parametrize(
    "remaining, connect_timeout, read_timeout, expected",
    [
        pytest.param(300, None, None, (60, 240), id="defaults_split_the_budget"),
        pytest.param(300, 5, 10, (5, 10), id="shorter_configured_timeouts_are_kept"),
        pytest.param(300, 500, 500, (150, 150), id="long_configured_timeouts_are_capped"),
        pytest.param(10, None, None, (5, 5), id="small_budget_is_shared"),
    ],
)
def test_split_timeout_within_deadline(remaining, connect_timeout, read_timeout, expected):
    connect, read = split_timeout_within_deadline(remaining, connect_timeout, read_timeout)

    assert (connect, read) == expected
    assert connect + read <= remaining


def test_no_request_is_sent_after_the_deadline():
    mocked_session = _session_with_200()
    http_client = HttpClient(
        name="test", logger=MagicMock(), session=mocked_session, deadline=time.monotonic() - 1
    )

    with pytest.raises(AirbyteTracedException) as exc_info:
        http_client.send_request(http_method="get", url="https://airbyte.io", request_kwargs={})

    assert exc_info.value.failure_type == FailureType.transient_error
    mocked_session.send.assert_not_called()


def test_user_defined_backoff_past_the_deadline_stops_instead_of_sleeping():
    mocked_session = MagicMock(spec=requests.Session)
    mocked_response = requests.Response()
    mocked_response.status_code = 429
    mocked_session.send.return_value = mocked_response
    backoff_strategy = MagicMock()
    backoff_strategy.backoff_time.return_value = 3600
    http_client = HttpClient(
        name="test",
        logger=MagicMock(),
        session=mocked_session,
        backoff_strategy=backoff_strategy,
        deadline=time.monotonic() + 30,
    )

    started = time.monotonic()
    with pytest.raises(AirbyteTracedException) as exc_info:
        http_client.send_request(http_method="get", url="https://airbyte.io", request_kwargs={})

    assert time.monotonic() - started < 5
    assert "ran out of time" in exc_info.value.message
    assert mocked_session.send.call_count == 1


def test_debug_log_of_outbound_request_masks_authorization_header():
    mocked_session = requests.Session()
    mocked_session.send = _session_with_200().send
    logger = MagicMock()
    http_client = HttpClient(name="test", logger=logger, session=mocked_session)

    http_client.send_request(
        http_method="get",
        url="https://airbyte.io",
        request_kwargs={},
        headers={"Authorization": "Basic c3ludGh1c2VyOlNZTlRIRVRJQw==", "X-Trace": "abc"},
    )

    debug_call = next(
        c for c in logger.debug.call_args_list if c.args[0] == "Making outbound API request"
    )
    logged_headers = debug_call.kwargs["extra"]["headers"]
    assert logged_headers["Authorization"] == "****"
    assert logged_headers["X-Trace"] == "abc"
