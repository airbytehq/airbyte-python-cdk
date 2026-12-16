#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import json
import re
from collections.abc import Callable
from copy import copy
from typing import Any, Optional

import requests
from requests.utils import guess_json_utf
from urllib3.response import HTTPResponse

from airbyte_cdk.utils.airbyte_secrets_utils import _redact_secrets

MESSAGE_DETAIL_MAX_CHARS = 200
BODY_EXCERPT_MAX_CHARS = 500
HANDLER_MESSAGE_MAX_CHARS = 1_000
EXCERPT_SOURCE_MAX_BYTES = 64 * 1024


def _media_type(response: requests.Response) -> str:
    try:
        content_type = response.headers.get("Content-Type")
    except Exception:
        return ""
    if not isinstance(content_type, str):
        return ""
    media_type = content_type.split(";", 1)[0].strip().lower()
    return media_type if re.fullmatch(r"[\w!#$&^.+-]+/[\w!#$&^.+-]+", media_type) else ""


def _content(response: requests.Response) -> bytes:
    try:
        if (
            getattr(response, "_content_consumed", None) is False
            and getattr(response, "_content", None) is False
            and response.raw is not None
        ):
            raw = response.raw
            if not callable(getattr(raw, "read", None)):
                return b""
            limit = EXCERPT_SOURCE_MAX_BYTES + 1
            if isinstance(raw, HTTPResponse):
                content = raw.read(limit, decode_content=True)
            else:
                content = raw.read(limit)
            if not isinstance(content, bytes):
                return b""
            if len(content) >= limit:
                response.close()
            # Later diagnostics and parsers share the same bounded read.
            response._content = content
            setattr(response, "_content_consumed", True)
        else:
            content = response.content
    except Exception:
        return b""
    return bytes(content) if isinstance(content, (bytes, bytearray)) else b""


def _declared_encoding(response: requests.Response) -> Optional[str]:
    encoding = getattr(response, "encoding", None)
    return encoding if isinstance(encoding, str) and encoding else None


def _load_json(content: bytes, encoding: Optional[str]) -> tuple[Any, str]:
    detected_encoding = guess_json_utf(content) or "utf-8"  # type: ignore[no-untyped-call]
    try:
        text = content.decode(detected_encoding)
    except UnicodeDecodeError:
        if not encoding:
            raise
        text = content.decode(encoding)
        detected_encoding = encoding
    return json.loads(text), detected_encoding


def _redact_strings(value: Any) -> Any:
    if isinstance(value, str):
        return _redact_secrets(value)
    if isinstance(value, list):
        return [_redact_strings(item) for item in value]
    if isinstance(value, dict):
        return {_redact_secrets(key): _redact_strings(item) for key, item in value.items()}
    return value


def _redacted_json(content: bytes, encoding: Optional[str]) -> Optional[str]:
    try:
        value, _ = _load_json(content, encoding)
        text = json.dumps(_redact_strings(value), ensure_ascii=False)
    except (ValueError, LookupError, RecursionError):
        return None
    return text.encode("utf-8", errors="replace").decode("utf-8")


def bounded_text(text: str, max_chars: int) -> str:
    one_line = " ".join(_redact_secrets(text).split())
    if max_chars <= 0:
        return ""
    if len(one_line) <= max_chars:
        return one_line
    suffix = "..."[:max_chars]
    return one_line[: max_chars - len(suffix)].rstrip() + suffix


def body_excerpt(response: requests.Response, max_chars: int = BODY_EXCERPT_MAX_CHARS) -> str:
    content = _content(response)
    media_type = _media_type(response)
    encoding = _declared_encoding(response)
    if len(content) <= EXCERPT_SOURCE_MAX_BYTES:
        redacted = _redacted_json(content, encoding)
        if redacted is not None:
            return bounded_text(redacted, max_chars)
    if len(content) > EXCERPT_SOURCE_MAX_BYTES or media_type != "text/plain":
        size = (
            f"more than {EXCERPT_SOURCE_MAX_BYTES}"
            if len(content) == EXCERPT_SOURCE_MAX_BYTES + 1
            else str(len(content))
        )
        return bounded_text(
            f"<{size} bytes of {media_type or 'untyped content'} not shown>", max_chars
        )
    try:
        text = content.decode("utf-8")
    except UnicodeDecodeError:
        try:
            text = content.decode(encoding or "utf-8", errors="replace")
        except LookupError:
            text = content.decode("utf-8", errors="replace")
    return bounded_text(text, max_chars)


def message_detail(
    parsed_error: Optional[str] | Callable[[requests.Response], Optional[str]],
    response: requests.Response,
    require_json: bool = True,
) -> Optional[str]:
    if require_json:
        content = _content(response)
        if len(content) > EXCERPT_SOURCE_MAX_BYTES:
            return None
        encoding = _declared_encoding(response)
        try:
            _, json_encoding = _load_json(content, encoding)
        except (ValueError, LookupError, RecursionError):
            return None
        if callable(parsed_error) and encoding and encoding.lower() != json_encoding.lower():
            # Keep the built-in parser on the same decoding path that validated the JSON.
            response = copy(response)
            response.encoding = json_encoding
    if callable(parsed_error):
        try:
            parsed_error = parsed_error(response)
        except Exception:
            return None
    if not isinstance(parsed_error, str):
        return None
    return bounded_text(parsed_error, MESSAGE_DETAIL_MAX_CHARS) or None
