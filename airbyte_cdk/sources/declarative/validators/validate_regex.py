# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

import re
from dataclasses import dataclass

from airbyte_cdk.models import FailureType
from airbyte_cdk.sources.declarative.validators.validation_strategy import ValidationStrategy
from airbyte_cdk.utils.traced_exception import AirbyteTracedException


@dataclass
class ValidateRegex(ValidationStrategy):
    """Validates an unmodified string against a regular expression."""

    pattern: str
    error_message: str | None = None

    def __post_init__(self) -> None:
        try:
            self._pattern = re.compile(self.pattern)
        except re.error as error:
            raise ValueError(
                f"ValidateRegex pattern {self.pattern!r} is not a valid regular expression: {error}"
            ) from error

    def validate(self, value: object, *, field_path: str | None = None) -> None:
        """Full-match a string, or raise `AirbyteTracedException` without echoing its value.

        Pass `field_path` as a keyword to include the configuration path in the error.
        Null and non-string values are rejected; `DpathValidator` skips missing keys.
        """
        if not isinstance(value, str) or self._pattern.fullmatch(value) is None:
            field = f"Configuration field '{field_path}'" if field_path else "Configuration value"
            guidance = self.error_message or "Enter a value in the required format."
            raise AirbyteTracedException(
                message=f"{field} does not match the required format. {guidance}",
                failure_type=FailureType.config_error,
            )
