#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import gzip
import io
from unittest.mock import Mock

import pytest
import requests
from urllib3.response import HTTPResponse

from airbyte_cdk.sources.streams.http.error_handlers._response_summary import (
    BODY_EXCERPT_MAX_CHARS,
    EXCERPT_SOURCE_MAX_BYTES,
    MESSAGE_DETAIL_MAX_CHARS,
    body_excerpt,
    message_detail,
)

SECRET = "synthetic/secret+é=="


@pytest.mark.parametrize("response", [Mock(), requests.Response()])
def test_no_readable_response_body(response: requests.Response) -> None:
    assert body_excerpt(response) == "<0 bytes of untyped content not shown>"
    assert message_detail("ignored", response) is None


@pytest.mark.parametrize("consumed", [False, True])
def test_streamed_response_excerpt(consumed: bool) -> None:
    response = requests.Response()
    response._content_consumed = consumed
    response.raw = io.BytesIO(b'{"message": "quota exceeded"}')
    response.headers["Content-Type"] = "application/json"
    if consumed:
        assert body_excerpt(response) == "<0 bytes of application/json not shown>"
        assert message_detail("ignored", response) is None
    else:
        assert body_excerpt(response) == '{"message": "quota exceeded"}'
        assert message_detail("quota exceeded", response) == "quota exceeded"


@pytest.mark.parametrize("compressed", [False, True])
def test_large_streamed_response_read_stops_at_excerpt_limit(mocker, compressed: bool) -> None:
    response = requests.Response()
    response.headers["Content-Type"] = "text/plain"
    body = b"x" * (4 * EXCERPT_SOURCE_MAX_BYTES)
    if compressed:
        response.raw = HTTPResponse(
            io.BytesIO(gzip.compress(body)),
            headers={"Content-Encoding": "gzip"},
            preload_content=False,
        )
    else:
        response.raw = io.BytesIO(body)
    read = mocker.spy(response.raw, "read")
    close = mocker.spy(response.raw, "close")

    assert message_detail("ignored", response) is None
    assert (
        body_excerpt(response)
        == f"<more than {EXCERPT_SOURCE_MAX_BYTES} bytes of text/plain not shown>"
    )
    assert len(response.content) == EXCERPT_SOURCE_MAX_BYTES + 1
    read.assert_called_once_with(
        EXCERPT_SOURCE_MAX_BYTES + 1, **({"decode_content": True} if compressed else {})
    )
    close.assert_called_once()


@pytest.mark.parametrize(
    "character, escaped", [("/", r"\/"), ("+", r"\u002B"), ("=", r"\u003d"), ("é", r"\u00e9")]
)
def test_json_masks_escaped_keys_and_values(mocker, character: str, escaped: str) -> None:
    mocker.patch("airbyte_cdk.utils.airbyte_secrets_utils.__SECRETS_FROM_CONFIG", [SECRET])
    encoded_secret = SECRET.replace(character, escaped)
    response = requests.Response()
    response.headers["Content-Type"] = "application/json"
    response._content = f'{{"{encoded_secret}": "key {encoded_secret}"}}'.encode()
    assert body_excerpt(response) == '{"****": "key ****"}'


@pytest.mark.parametrize("encoding", ["utf-8", "iso-8859-1"])
@pytest.mark.parametrize("media_type", ["text/plain", "application/json"])
def test_excerpt_decodes_utf8_first_then_declared_charset(
    mocker, encoding: str, media_type: str
) -> None:
    mocker.patch("airbyte_cdk.utils.airbyte_secrets_utils.__SECRETS_FROM_CONFIG", [SECRET])
    response = requests.Response()
    response.headers["Content-Type"] = f"{media_type}; charset=iso-8859-1"
    response.encoding = "iso-8859-1"
    text = f"rejected {SECRET}"
    response._content = (
        f'{{"message": "{text}"}}' if media_type == "application/json" else text
    ).encode(encoding)
    if media_type == "application/json":
        assert body_excerpt(response) == '{"message": "rejected ****"}'
        assert message_detail(lambda r: r.json()["message"], response) == "rejected ****"
    else:
        assert body_excerpt(response) == "rejected ****"


@pytest.mark.parametrize(
    "media_type, content",
    [
        ("application/json", rb'{"message": "synthetic\/secret\u002B\u00e9\u003d\u003d"'),
        ("text/plain", b"x" * 70_000),
    ],
)
def test_broken_json_and_oversized_bodies_are_not_quoted(media_type: str, content: bytes) -> None:
    response = requests.Response()
    response.headers["Content-Type"] = media_type
    response._content = content
    assert body_excerpt(response) == f"<{len(content)} bytes of {media_type} not shown>"


def test_utf8_bom_does_not_trigger_raw_json_fallback(mocker) -> None:
    mocker.patch("airbyte_cdk.utils.airbyte_secrets_utils.__SECRETS_FROM_CONFIG", [SECRET])
    response = requests.Response()
    response.headers["Content-Type"] = "application/json"
    response.encoding = "utf-8"
    response._content = (
        r'{"message": "rejected synthetic\/secret\u002b\u00e9\u003d\u003d"}'
    ).encode("utf-8-sig")
    assert message_detail(lambda r: r.json()["message"], response) == "rejected ****"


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
