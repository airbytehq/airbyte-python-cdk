#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import json
import logging
from typing import Any, Mapping

import pytest

from airbyte_cdk.entrypoint import AirbyteEntrypoint
from airbyte_cdk.logger import AirbyteLogFormatter
from airbyte_cdk.models import ConnectorSpecification, Status, Type
from airbyte_cdk.sources import AbstractSource
from airbyte_cdk.sources.declarative.requesters.error_handlers.default_error_handler import (
    DefaultErrorHandler,
)
from airbyte_cdk.sources.declarative.requesters.error_handlers.http_response_filter import (
    HttpResponseFilter,
)
from airbyte_cdk.sources.streams.http.error_handlers._response_summary import (
    HANDLER_MESSAGE_MAX_CHARS,
)
from airbyte_cdk.sources.streams.http.http_client import HttpClient
from airbyte_cdk.utils.traced_exception import AirbyteTracedException

URL = "https://example.com/records"
SECRET = "synthetic/token+é=="
ESCAPED_SECRET = r"synthetic\/token\u002B\u00e9\u003d\u003d"
HEADER = "synthetic-response-header"
REQUEST_BODY = "synthetic-request-body"


class CheckingSource(AbstractSource):
    error: AirbyteTracedException

    def __init__(self, client: HttpClient, stream: bool) -> None:
        self.client = client
        self.stream = stream

    def check_connection(self, logger: logging.Logger, config: Mapping[str, Any]):
        try:
            self.client.send_request("POST", URL, {"stream": self.stream}, data=REQUEST_BODY)
        except AirbyteTracedException as exc:
            self.error = exc
            return False, exc
        return True, None

    def streams(self, config: Mapping[str, Any]):
        return []


@pytest.mark.parametrize("status", [404, 418, 422, 500])
@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize(
    "content_type, body",
    [
        ("text/html", "<html>remote-html-" + "H" * 10_240 + "</html>"),
        ("text/plain", "remote-plain\n" + "P" * 10_240),
        ("application/json", json.dumps({"message": "remote-json\n" + "J" * 10_240})),
        ("application/problem+json", f'{{"message": "Invalid token {ESCAPED_SECRET}"}}'),
    ],
    ids=["html", "plain", "long-json", "token-json"],
)
def test_http_error_output_is_bounded(
    requests_mock, mocker, caplog, status: int, content_type: str, body: str, stream: bool
) -> None:
    mocker.patch("airbyte_cdk.utils.airbyte_secrets_utils.__SECRETS_FROM_CONFIG", [])
    requests_mock.post(
        URL,
        status_code=status,
        text=body,
        headers={"Content-Type": content_type, "X-Private": HEADER},
    )
    logger = logging.getLogger(__name__)
    caplog.set_level(logging.INFO)
    handler = DefaultErrorHandler(
        parameters={},
        config={},
        max_retries=0,
        response_filters=[
            HttpResponseFilter(parameters={}, config={}, http_codes={418}, action="FAIL")
        ],
    )
    source = CheckingSource(HttpClient("records", logger, error_handler=handler), stream)
    spec = ConnectorSpecification(
        connectionSpecification={
            "type": "object",
            "properties": {"token": {"type": "string", "airbyte_secret": True}},
        }
    )
    [connection] = AirbyteEntrypoint(source).check(spec, {"token": SECRET})
    assert connection.type == Type.CONNECTION_STATUS
    assert connection.connectionStatus.status == Status.FAILED

    trace = source.error.as_sanitized_airbyte_message()
    assert trace.type == Type.TRACE
    error = trace.trace.error
    assert error.message == connection.connectionStatus.message
    assert error.stack_trace
    assert len(error.message) <= (400 if status == 422 else 300)
    assert len(error.internal_message) <= 850
    assert "Response body:" not in error.message
    assert "Response body:" not in error.stack_trace
    assert "Response body:" in error.internal_message

    formatter = AirbyteLogFormatter()
    logs = [json.loads(formatter.format(record)) for record in caplog.records]
    assert all(log["type"] == "LOG" for log in logs)
    log_lines = [line for log in logs for line in log["log"]["message"].splitlines()]
    assert any("Response body:" in line for line in log_lines)
    for output in [error.message, error.internal_message, error.stack_trace, *log_lines]:
        for omitted in [
            SECRET,
            ESCAPED_SECRET,
            HEADER,
            REQUEST_BODY,
            "X-Private",
            "H" * 501,
            "P" * 501,
            "J" * 501,
        ]:
            assert omitted not in output
    assert all(len(line) <= 820 for line in log_lines)

    if status == 404:
        assert "404" in error.message and "Not found" in error.message
    elif status == 418:
        expected = f"'POST' request to '{URL}' failed with status code '418'"
        if content_type == "application/json":
            assert error.message.startswith(f"{expected}: remote-json ")
            assert len(error.message.removeprefix(f"{expected}: ")) == 200
        elif content_type == "application/problem+json":
            assert error.message == f"{expected}: Invalid token ****"
        else:
            assert error.message == expected
    else:
        assert "Exhausted available request attempts" in error.message
        if status == 422:
            assert "Response was not ok: `422 Client Error" in error.message
            if content_type == "application/json":
                assert "`: remote-json " in error.message
            elif content_type == "application/problem+json":
                assert error.message.endswith("`: Invalid token ****")
        else:
            assert "HTTP Status Code: 500" in error.message
            assert "remote-json" not in error.message
            assert "Invalid token" not in error.message

    excerpt = error.internal_message.split("Response body: ", 1)[1].split(" Exception: ", 1)[0]
    assert len(excerpt) <= 500
    assert len(excerpt.splitlines()) == 1
    assert any(excerpt in line for line in log_lines)
    if content_type == "text/html":
        assert excerpt == f"<{len(body)} bytes of text/html not shown>"
        assert "remote-html" not in error.stack_trace
    elif content_type == "application/problem+json":
        assert excerpt == '{"message": "Invalid token ****"}'
    else:
        assert len(excerpt) == 500
        assert excerpt.endswith("...")


@pytest.mark.parametrize("status", [403, 404, 418])
@pytest.mark.parametrize("handler_message", [None, "Configured failure."])
def test_internal_message_identifies_the_failed_request(
    requests_mock, status: int, handler_message: str | None
) -> None:
    url = f"{URL}?id=42"
    requests_mock.get(url, status_code=status, json={"message": "remote detail."})
    handler = DefaultErrorHandler(
        parameters={},
        config={},
        response_filters=[
            HttpResponseFilter(
                parameters={},
                config={},
                http_codes={status},
                action="FAIL",
                error_message=handler_message or "",
            )
        ],
    )
    client = HttpClient("records", logging.getLogger(__name__), error_handler=handler)
    with pytest.raises(AirbyteTracedException) as exc:
        client.send_request("GET", url, {})
    failure = f"'GET' request to '{url}' failed with status code '{status}'"
    assert exc.value.internal_message.startswith(
        f"{failure} and error message: 'remote detail.'. Response body:"
    )
    if handler_message:
        assert exc.value.message == handler_message
    elif status == 418:
        assert exc.value.message == f"{failure}: remote detail."
    else:
        assert exc.value.message.startswith(f"HTTP Status Code: {status}.")


def test_fail_omits_missing_error_detail(requests_mock) -> None:
    requests_mock.get(URL, status_code=403, text="Denied", headers={"Content-Type": "text/plain"})
    client = HttpClient("records", logging.getLogger(__name__))

    with pytest.raises(AirbyteTracedException) as exc:
        client.send_request("GET", URL, {})

    assert exc.value.internal_message == (
        f"'GET' request to '{URL}' failed with status code '403'. Response body: Denied"
    )


@pytest.mark.parametrize(
    "status, body, predicate, exit_on_rate_limit",
    [
        (200, {"errors": ["synthetic@example.com"]}, "{{ 'errors' in response }}", False),
        (429, {"message": "quota reached"}, None, True),
    ],
)
def test_exhausted_retries_only_quote_failed_responses(
    requests_mock, caplog, status: int, body: dict, predicate: str | None, exit_on_rate_limit: bool
) -> None:
    requests_mock.get(URL, status_code=status, json=body)
    filters = (
        [HttpResponseFilter(parameters={}, config={}, predicate=predicate, action="RETRY")]
        if predicate
        else []
    )
    handler = DefaultErrorHandler(parameters={}, config={}, max_retries=0, response_filters=filters)
    client = HttpClient("records", logging.getLogger(__name__), error_handler=handler)
    with pytest.raises(AirbyteTracedException) as exc:
        client.send_request("GET", URL, {}, exit_on_rate_limit=exit_on_rate_limit)
    assert "Response body:" not in exc.value.message
    if status == 200:
        assert "synthetic@example.com" not in exc.value.internal_message
        assert "synthetic@example.com" not in caplog.text
        assert "Response body:" not in exc.value.internal_message
    else:
        assert exc.value.message == "API rate limit exceeded."
        assert (
            'Response body: {"message": "quota reached"} Last exception:'
            in exc.value.internal_message
        )


def test_manifest_fail_accepts_non_string_handler_message(requests_mock) -> None:
    requests_mock.get(URL, status_code=403, json={"errors": [{"code": 17, "detail": "Bad filter"}]})
    handler = DefaultErrorHandler(
        parameters={},
        config={},
        response_filters=[
            HttpResponseFilter(
                parameters={},
                config={},
                http_codes={403},
                action="FAIL",
                error_message="{{ response.errors }}",
            )
        ],
    )
    with pytest.raises(AirbyteTracedException, match="Bad filter"):
        HttpClient("records", logging.getLogger(__name__), error_handler=handler).send_request(
            "GET", URL, {}
        )


@pytest.mark.parametrize(
    "action", ["FAIL", "RETRY", "REDUCE_PAGE_SIZE", "SPLIT_REQUEST_WINDOW", "IGNORE"]
)
def test_handler_message_is_masked_and_bounded(requests_mock, mocker, caplog, action: str) -> None:
    mocker.patch("airbyte_cdk.utils.airbyte_secrets_utils.__SECRETS_FROM_CONFIG", [SECRET])
    requests_mock.get(URL, status_code=403, json={"message": "remote detail"})
    handler = DefaultErrorHandler(
        parameters={},
        config={},
        max_retries=0,
        response_filters=[
            HttpResponseFilter(
                parameters={},
                config={},
                http_codes={403},
                action=action,
                error_message=f"Invalid token {SECRET}\n" + "x" * HANDLER_MESSAGE_MAX_CHARS,
            )
        ],
    )
    client = HttpClient("records", logging.getLogger(__name__), error_handler=handler)
    if action == "IGNORE":
        with caplog.at_level(logging.INFO):
            client.send_request("GET", URL, {})
        message = next(
            record.getMessage()
            for record in caplog.records
            if "Invalid token" in record.getMessage()
        )
    else:
        with pytest.raises(AirbyteTracedException) as exc:
            client.send_request("GET", URL, {})
        message = exc.value.message.split("Exception: ", 1)[-1]
        if action in ("REDUCE_PAGE_SIZE", "SPLIT_REQUEST_WINDOW"):
            message = message.split(": ", 1)[1]
    assert message.startswith("Invalid token **** ")
    assert len(message) == HANDLER_MESSAGE_MAX_CHARS
