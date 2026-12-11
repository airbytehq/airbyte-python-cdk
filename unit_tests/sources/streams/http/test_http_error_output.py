#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import json
import logging
from typing import Any, Mapping

import pytest
import requests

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
from airbyte_cdk.sources.streams.http.http_client import HttpClient
from airbyte_cdk.utils.traced_exception import AirbyteTracedException

URL = "https://example.com/records"
SECRET = "synthetic-token-123456"
HEADER = "synthetic-response-header"
REQUEST_BODY = "synthetic-request-body"


class CheckingSource(AbstractSource):
    error: AirbyteTracedException

    def __init__(self, client: HttpClient) -> None:
        self.client = client

    def check_connection(self, logger: logging.Logger, config: Mapping[str, Any]):
        try:
            self.client.send_request("POST", URL, {}, data=REQUEST_BODY)
        except AirbyteTracedException as exc:
            self.error = exc
            return False, exc
        return True, None

    def streams(self, config: Mapping[str, Any]):
        return []


@pytest.mark.parametrize("status", [404, 418, 422, 500])
@pytest.mark.parametrize(
    "content_type, body",
    [
        ("text/html", "<html>remote-html-" + "H" * 10_240 + "</html>"),
        ("text/plain", "remote-plain\n" + "P" * 10_240),
        ("application/json", json.dumps({"message": "remote-json\n" + "J" * 10_240})),
        ("application/problem+json", json.dumps({"message": f"Invalid token {SECRET}"})),
    ],
    ids=["html", "plain", "long-json", "token-json"],
)
def test_http_error_output_is_bounded(
    requests_mock, mocker, caplog, status: int, content_type: str, body: str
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
    source = CheckingSource(HttpClient("records", logger, error_handler=handler))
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
    assert len(error.message) <= 300
    assert len(error.internal_message) <= len(error.message) + 520
    assert "Response body:" not in error.message
    assert "Response body:" not in error.stack_trace
    assert "Response body:" in error.internal_message

    formatter = AirbyteLogFormatter()
    logs = [json.loads(formatter.format(record)) for record in caplog.records]
    assert all(log["type"] == "LOG" for log in logs)
    log_lines = [line for log in logs for line in log["log"]["message"].splitlines()]
    assert any("Response body:" in line for line in log_lines)
    for output in [error.message, error.internal_message, error.stack_trace, *log_lines]:
        for omitted in [SECRET, HEADER, REQUEST_BODY, "X-Private", "H" * 501, "P" * 501, "J" * 501]:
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
        else:
            assert "HTTP Status Code: 500" in error.message
        assert "remote-json" not in error.message
        assert "Invalid token" not in error.message

    excerpt = error.internal_message.split("Response body: ", 1)[1]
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
