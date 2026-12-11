#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import json
import re
from collections.abc import Callable
from typing import Optional

import requests

from airbyte_cdk.utils.airbyte_secrets_utils import redact_config_secrets

MESSAGE_DETAIL_MAX_CHARS = 200
BODY_EXCERPT_MAX_CHARS = 500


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
        # Reading Response.content here could consume an unread stream.
        content = getattr(response, "_content", None)
        if content is False:
            return b""
        if content is None:
            content = response.content
    except Exception:
        return b""
    return bytes(content) if isinstance(content, (bytes, bytearray)) else b""


def _decodes_as_json(content: bytes) -> bool:
    try:
        json.loads(content)
        return True
    except (ValueError, RecursionError):
        return False


def _is_json(media_type: str, content: bytes) -> bool:
    return (
        media_type == "application/json"
        or media_type.endswith("+json")
        or _decodes_as_json(content)
    )


def is_json_response(response: requests.Response) -> bool:
    return _is_json(_media_type(response), _content(response))


def bounded_text(text: str, max_chars: int) -> str:
    one_line = " ".join(redact_config_secrets(text).split())
    if max_chars <= 0:
        return ""
    if len(one_line) <= max_chars:
        return one_line
    suffix = "..."[:max_chars]
    return one_line[: max_chars - len(suffix)].rstrip() + suffix


def body_excerpt(response: requests.Response, max_chars: int = BODY_EXCERPT_MAX_CHARS) -> str:
    content = _content(response)
    media_type = _media_type(response)
    if media_type != "text/plain" and not _is_json(media_type, content):
        return bounded_text(
            f"<{len(content)} bytes of {media_type or 'untyped content'} not shown>", max_chars
        )
    try:
        encoding = response.encoding
        text = content.decode(
            encoding if isinstance(encoding, str) and encoding else "utf-8", errors="replace"
        )
    except Exception:
        text = content.decode("utf-8", errors="replace")
    return bounded_text(text, max_chars)


def message_detail(
    parsed_error: Optional[str] | Callable[[requests.Response], Optional[str]],
    response: requests.Response,
) -> Optional[str]:
    if not _decodes_as_json(_content(response)):
        return None
    if callable(parsed_error):
        try:
            parsed_error = parsed_error(response)
        except Exception:
            return None
    if not isinstance(parsed_error, str):
        return None
    return bounded_text(parsed_error, MESSAGE_DETAIL_MAX_CHARS) or None
