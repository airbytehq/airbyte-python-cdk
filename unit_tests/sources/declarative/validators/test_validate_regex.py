# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

import pytest

from airbyte_cdk.models import FailureType
from airbyte_cdk.sources.declarative.validators import ValidateRegex
from airbyte_cdk.utils.traced_exception import AirbyteTracedException


@pytest.mark.parametrize("value", ["tenant-123", "12345", "a", "a" * 63])
def test_validate_regex_accepts_plain_strings(value: str) -> None:
    ValidateRegex(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?").validate(value)


@pytest.mark.parametrize(
    "value",
    ["tenant.okta.com", "a/b", "tenant\n", '"tenant"', "-tenant", "a" * 64, 12345, None],
)
def test_validate_regex_rejects_nonmatching_values_without_echoing_them(value: object) -> None:
    strategy = ValidateRegex(
        r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?",
        error_message="Enter a single tenant label.",
    )
    with pytest.raises(AirbyteTracedException) as exc:
        strategy.validate(value, field_path="credentials/domain")

    assert exc.value.failure_type == FailureType.config_error
    assert exc.value.internal_message is None
    assert exc.value.message == (
        "Configuration field 'credentials/domain' does not match the required format. "
        "Enter a single tenant label."
    )


def test_validate_regex_rejects_malformed_pattern_on_construction() -> None:
    with pytest.raises(
        ValueError, match=r"ValidateRegex pattern '\[' is not a valid regular expression"
    ):
        ValidateRegex("[")


def test_validate_regex_uses_default_message_without_path_or_guidance() -> None:
    with pytest.raises(AirbyteTracedException) as exc:
        ValidateRegex("[a-z]+").validate("invalid value")

    assert exc.value.message == (
        "Configuration value does not match the required format. "
        "Enter a value in the required format."
    )
