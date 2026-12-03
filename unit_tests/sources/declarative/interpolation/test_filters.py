#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#
import base64
import hashlib
import hmac as hmac_lib
import time

import pytest

from airbyte_cdk.sources.declarative.interpolation.jinja import JinjaInterpolation

interpolation = JinjaInterpolation()


def test_hash_md5_no_salt() -> None:
    input_string = "abcd"
    s = "{{ '%s' | hash('md5') }}" % input_string
    filter_hash = interpolation.eval(s, config={})

    # compute expected hash calling hashlib directly
    hash_obj = hashlib.md5()
    hash_obj.update(str(input_string).encode("utf-8"))
    hashlib_computed_hash = hash_obj.hexdigest()

    assert filter_hash == hashlib_computed_hash


def test_hash_md5_on_numeric_value() -> None:
    input_value = 123.456
    s = "{{ %f | hash('md5') }}" % input_value
    filter_hash = interpolation.eval(s, config={})

    # compute expected hash calling hashlib directly
    hash_obj = hashlib.md5()
    hash_obj.update(str(input_value).encode("utf-8"))
    hashlib_computed_hash = hash_obj.hexdigest()

    assert filter_hash == hashlib_computed_hash


def test_hash_md5_with_salt() -> None:
    input_string = "test_input_string"
    input_salt = "test_input_salt"

    s = "{{ '%s' | hash('md5', '%s' ) }}" % (input_string, input_salt)
    filter_hash = interpolation.eval(s, config={})

    # compute expected value calling hashlib directly
    hash_obj = hashlib.md5()
    hash_obj.update(str(input_string + input_salt).encode("utf-8"))
    hashlib_computed_hash = hash_obj.hexdigest()

    assert filter_hash == hashlib_computed_hash


@pytest.mark.parametrize(
    "input_string",
    ["test_input_client_id", "some_client_secret_1", "12345", "775.78"],
)
def test_base64encode(input_string: str) -> None:
    s = "{{ '%s' | base64encode }}" % input_string
    filter_base64encode = interpolation.eval(s, config={})

    # compute expected base64encode calling base64 library directly
    base64_obj = base64.b64encode(input_string.encode("utf-8")).decode()

    assert filter_base64encode == base64_obj


@pytest.mark.parametrize(
    "input_string, expected_string",
    [
        ("aW5wdXRfc3RyaW5n", "input_string"),
        ("YWlyYnl0ZQ==", "airbyte"),
        ("cGFzc3dvcmQ=", "password"),
    ],
)
def test_base64decode(input_string: str, expected_string: str) -> None:
    s = "{{ '%s' | base64decode }}" % input_string
    filter_base64decode = interpolation.eval(s, config={})

    assert filter_base64decode == expected_string


def test_regex_search_valid() -> None:
    expression_with_regex = "{{ '<https://this-is-test-link.com/?page=2>; rel=\"next\"' | regex_search('<(.*)>; rel=.*') }}"

    val = interpolation.eval(expression_with_regex, {})
    assert val == "https://this-is-test-link.com/?page=2"


def test_regex_search_no_match_group() -> None:
    # If no group is set in the regular expression, the result will be an empty string
    expression_with_regex = "{{ '<https://this-is-test-link.com/?page=2>; rel=\"next\"' | regex_search('<.*>; rel=.*') }}"

    val = interpolation.eval(expression_with_regex, {})
    assert val is None


def test_regex_search_no_match() -> None:
    # If no group is set in the regular expression, the result will be an empty string
    expression_with_regex = (
        "{{ '<https://this-is-test-link.com/?page=2>; rel=\"next\"' | regex_search('WATWATWAT') }}"
    )

    val = interpolation.eval(expression_with_regex, {})

    assert val is None


@pytest.mark.parametrize(
    "expression, expected",
    [
        pytest.param(
            "{{ 'hello world' | regex_replace('world', 'there') }}",
            "hello there",
            id="basic_replacement",
        ),
        pytest.param(
            "{{ 'abc123def456' | regex_replace('[0-9]+', '') }}",
            "abcdef",
            id="regex_pattern_strip_digits",
        ),
        pytest.param(
            "{{ 'hello world' | regex_replace('xyz', 'replaced') }}",
            "hello world",
            id="no_match_returns_original",
        ),
        pytest.param(
            "{{ 'aaa bbb aaa' | regex_replace('aaa', 'ccc') }}",
            "ccc bbb ccc",
            id="multiple_occurrences",
        ),
        pytest.param(
            "{{ 'https://user:password@example.test/path' | regex_replace('(?i)(?<=^https://)[^/?#]*@|(?<=^http:/{2})[^/?#]*@', '') }}",
            "https://example.test/path",
            id="customer_io_lookbehind",
        ),
        pytest.param(
            "{{ 'page.token=abc%3D' | regex_replace('%3[Dd]', '=') }}",
            "page.token=abc=",
            id="reddit_ads_character_class",
        ),
    ],
)
def test_regex_replace(expression: str, expected: str) -> None:
    val = interpolation.eval(expression, {})
    assert val == expected


@pytest.mark.parametrize(
    "value, pattern, expected",
    [
        pytest.param(
            "https://example.test/items?updatedAtAfter=2026-12-02T00:00:00Z&limit=50",
            r"updatedAtAfter=([^&]+)",
            "2026-12-02T00:00:00Z",
            id="pardot_query_parameter",
        ),
        pytest.param(
            "https://example.test/items?page=42",
            r"page=(\d+)",
            42,
            id="ubidots_page_number",
        ),
        pytest.param(
            "https://example.test/items?next=abcDEF09~",
            r"next=([0-9a-fA-F~]+)",
            "abcDEF09~",
            id="shortcut_cursor",
        ),
        pytest.param(
            "https://docs.google.com/spreadsheets/d/abcDEF0123456789_-xyz/edit",
            r"/([-\w]{20,})([/]?)",
            "abcDEF0123456789_-xyz",
            id="google_sheets_identifier",
        ),
        pytest.param(
            "https://docs.google.com/spreadsheets/d/abcDEF0123456789_-xyz/edit",
            r"^(https://.*)",
            "https://docs.google.com/spreadsheets/d/abcDEF0123456789_-xyz/edit",
            id="google_sheets_url",
        ),
        pytest.param(
            "SELECT campaign.id, segments.date FROM campaign",
            r"(?i)(\bSELECT\b[\s\S]*?segments\.date[\s\S]*?\bFROM\b)",
            "SELECT campaign.id, segments.date FROM",
            id="google_ads_multiline_query",
        ),
        pytest.param(
            "SELECT campaign.id FROM campaign ORDER BY segments.date DESC",
            r"(?i)(\bORDER\s+BY\b[\s\S]*?segments\.date)",
            "ORDER BY segments.date",
            id="google_ads_order_by",
        ),
        pytest.param(
            "SELECT click_view.gclid FROM click_view",
            r"(?i)(\bFROM\s+click_view\b)",
            "FROM click_view",
            id="google_ads_click_view",
        ),
        pytest.param(
            "https://api.calendly.test/scheduled_events/event-123",
            r"\/([a-zA-Z0-9-]*)$",
            "event-123",
            id="calendly_uri",
        ),
        pytest.param(
            "https://graph.test/items?$skiptoken=opaque%2Bvalue&limit=50",
            r"\$skiptoken=([^&]+)",
            "opaque%2Bvalue",
            id="microsoft_skiptoken",
        ),
        pytest.param(
            "<https://api.test/items?endingBefore=cursor123&limit=50>; rel=next",
            r"endingBefore=([^&]+)",
            "cursor123",
            id="cisco_meraki_link_header",
        ),
        pytest.param(
            "<https://api.test/items?endingBefore=cursor123>; rel=next",
            r"rel=next",
            None,
            id="cisco_meraki_group_less_search",
        ),
        pytest.param(
            "missing r_ads and rw_ads scopes",
            r"(?<![a-zA-Z0-9_])((?:r|rw)_[a-z_]{1,60})(?![a-zA-Z0-9_])",
            "r_ads",
            id="linkedin_lookarounds",
        ),
        pytest.param(
            "Issues are disabled for this repository",
            r"(?i)\b(issues|projects|discussions) (?:are|is) disabled\b",
            "Issues",
            id="github_inline_flag_and_noncapturing_group",
        ),
        pytest.param(
            "airbytehq/airbyte",
            r"^((airbytehq/.*)|(acme/data-.*))$",
            "airbytehq/airbyte",
            id="github_dynamically_constructed_alternation",
        ),
    ],
)
def test_regex_search_supports_connector_pattern_forms(
    value: str, pattern: str, expected: object
) -> None:
    result = interpolation.eval(
        "{{ value | regex_search(pattern) }}", config={}, value=value, pattern=pattern
    )

    assert result == expected


CURRENT_CONNECTOR_SEARCH_PATTERNS = (
    r"\/([a-zA-Z0-9-]*)$",
    r"endingBefore=([^&]+)",
    r"rel=next",
    r"cursor=([^&]+)",
    r"(?i)\b(issues|projects|discussions) (?:are|is) disabled\b",
    r"/attempts/([0-9]+)(?:[/?#]|$)",
    r"/repos/([^/]+/[^/]+)/",
    r"[?&]page=([0-9]+)",
    r"^(.*[*].*)$",
    r"^([^*]+)$",
    r"^([^/]+)/[^/]*[*]",
    r"Retry after (\S+Z)",
    r"(?i)(\bFROM\s+click_view\b)",
    r"(?i)(\bORDER\s+BY\b[\s\S]*?segments\.date)",
    r"(?i)(\bSELECT\b[\s\S]*?segments\.date[\s\S]*?\bFROM\b)",
    r"(?<![a-zA-Z0-9_])((?:r|rw)_[a-z_]{1,60})(?![a-zA-Z0-9_])",
    r"(?<![a-zA-Z0-9_])((?:r|rw|w)_[a-z_]{1,60})(?![a-zA-Z0-9_])",
    r"\$skiptoken=([^&]+)",
    r"[?&]token=([^&]+)",
    r"ad_accounts/([^/]+)/reports",
    r"createdAtAfter=([^&]+)",
    r"next=([0-9a-fA-F~]+)",
    r"[?&]cursor=([^&]+)",
    r"page=(\d+)",
    r"^(https://[a-z0-9-]+\.onuptick\.com)/?$",
    r"sentAtAfter=([^&]+)",
    r"updatedAtAfter=([^&]+)",
)

CURRENT_CONNECTOR_REPLACE_PATTERNS = (
    r"(?i)(?<=^https://)[^/?#]*@|(?<=^http:/{2})[^/?#]*@",
    r"%3[Dd]",
)


@pytest.mark.parametrize("pattern", CURRENT_CONNECTOR_SEARCH_PATTERNS)
def test_regex_search_compiles_current_connector_patterns(pattern: str) -> None:
    interpolation.eval("{{ value | regex_search(pattern) }}", config={}, value="", pattern=pattern)


@pytest.mark.parametrize("pattern", CURRENT_CONNECTOR_REPLACE_PATTERNS)
def test_regex_replace_compiles_current_connector_patterns(pattern: str) -> None:
    result = interpolation.eval(
        "{{ value | regex_replace(pattern, '') }}", config={}, value="", pattern=pattern
    )

    assert result is None


@pytest.mark.parametrize(
    "expression",
    [
        pytest.param("{{ value | regex_search('(a|aa)+$') }}", id="regex_search"),
        pytest.param("{{ value | regex_replace('(a|aa)+$', 'replacement') }}", id="regex_replace"),
    ],
)
def test_regex_filters_stop_catastrophic_backtracking(expression: str) -> None:
    value = "a" * 100 + "!"

    started = time.perf_counter()
    with pytest.raises(ValueError, match="Regex operation exceeded"):
        interpolation.eval(expression, config={}, value=value)

    assert time.perf_counter() - started < 1.0


def test_hmac_sha256_default() -> None:
    message = "test_message"
    secret_key = "test_secret_key"

    s = "{{ '%s' | hmac('%s') }}" % (message, secret_key)
    filter_hmac = interpolation.eval(s, config={})

    # compute expected hmac using the hmac library directly
    hmac_obj = hmac_lib.new(
        key=secret_key.encode("utf-8"), msg=message.encode("utf-8"), digestmod=hashlib.sha256
    )
    expected_hmac = hmac_obj.hexdigest()

    assert filter_hmac == expected_hmac


def test_hmac_sha256_explicit() -> None:
    message = "test_message"
    secret_key = "test_secret_key"

    s = "{{ '%s' | hmac('%s', 'sha256') }}" % (message, secret_key)
    filter_hmac = interpolation.eval(s, config={})

    # compute expected hmac using the hmac library directly
    hmac_obj = hmac_lib.new(
        key=secret_key.encode("utf-8"), msg=message.encode("utf-8"), digestmod=hashlib.sha256
    )
    expected_hmac = hmac_obj.hexdigest()

    assert filter_hmac == expected_hmac


def test_hmac_with_numeric_value() -> None:
    message = 12345
    secret_key = "test_secret_key"

    s = "{{ %d | hmac('%s') }}" % (message, secret_key)
    filter_hmac = interpolation.eval(s, config={})

    # compute expected hmac using the hmac library directly
    hmac_obj = hmac_lib.new(
        key=secret_key.encode("utf-8"), msg=str(message).encode("utf-8"), digestmod=hashlib.sha256
    )
    expected_hmac = hmac_obj.hexdigest()

    assert filter_hmac == expected_hmac


def test_hmac_with_invalid_hash_type() -> None:
    message = "test_message"
    secret_key = "test_secret_key"

    s = "{{ '%s' | hmac('%s', 'md5') }}" % (message, secret_key)

    with pytest.raises(ValueError):
        interpolation.eval(s, config={})
