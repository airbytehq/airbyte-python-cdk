#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

from unittest.mock import Mock

import pytest
import requests

from airbyte_cdk.sources.streams.http.error_handlers.response_summary import (
    BODY_EXCERPT_MAX_CHARS,
    MESSAGE_DETAIL_MAX_CHARS,
    body_excerpt,
    is_json_response,
    message_detail,
)


@pytest.mark.parametrize("response", [Mock(), requests.Response()])
def test_no_readable_response_body(response: requests.Response) -> None:
    assert not is_json_response(response)
    assert body_excerpt(response) == "<0 bytes of untyped content not shown>"
    assert message_detail("ignored", response) is None


@pytest.mark.parametrize("consumed", [False, True])
def test_streamed_response_is_not_read(consumed: bool) -> None:
    response = requests.Response()
    response._content_consumed = consumed
    response.raw = Mock()
    response.headers["Content-Type"] = "application/json"
    assert is_json_response(response)
    assert body_excerpt(response) == ""
    assert message_detail("ignored", response) is None
    response.raw.stream.assert_not_called()


@pytest.mark.parametrize("encoding", ["nonexistent-encoding", "hex", None])
def test_invalid_encoding_falls_back_to_utf8(encoding: str | None) -> None:
    response = requests.Response()
    response._content = b"first\n second\xff"
    response.headers["Content-Type"] = "Text/Plain; charset=broken"
    response.encoding = encoding
    assert body_excerpt(response) == "first second\ufffd"


def test_invalid_json_does_not_produce_message_detail() -> None:
    response = requests.Response()
    response.headers["Content-Type"] = "application/problem+json"
    response._content = b"not a JSON error message"
    assert is_json_response(response)
    assert message_detail(response._content.decode(), response) is None


def test_parser_failure_does_not_replace_original_error() -> None:
    response = requests.Response()
    response._content = b'{"message": "original error"}'
    parser = Mock(side_effect=RuntimeError)
    assert message_detail(parser, response) is None
    parser.assert_called_once_with(response)


@pytest.mark.parametrize("limit", [MESSAGE_DETAIL_MAX_CHARS, BODY_EXCERPT_MAX_CHARS])
def test_secrets_crossing_the_limit_are_masked(mocker, limit: int) -> None:
    secret = "synthetic-secret-token"
    mocker.patch("airbyte_cdk.utils.airbyte_secrets_utils.__SECRETS_FROM_CONFIG", [secret])
    prefix = "x" * (limit - 5)
    response = requests.Response()
    response._content = (
        f'{{"message":"{prefix}{secret}{"y" * limit}"}}'.encode()
        if limit == MESSAGE_DETAIL_MAX_CHARS
        else f"{prefix}{secret}{'y' * limit}".encode()
    )
    if limit == MESSAGE_DETAIL_MAX_CHARS:
        result = message_detail(response.json()["message"], response)
    else:
        response.headers["Content-Type"] = "text/plain"
        result = body_excerpt(response)
    assert result == f"{prefix}**..."
    assert len(result) == limit
