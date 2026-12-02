#
# Copyright (c) 2025 Airbyte, Inc., all rights reserved.
#

import json
from dataclasses import dataclass
from typing import Any, Mapping

import jsonschema

from airbyte_cdk.sources.declarative.validators.validation_strategy import ValidationStrategy
from airbyte_cdk.sources.utils.schema_helpers import NO_EXTERNAL_SCHEMA_RETRIEVAL

_REFERENCE_KEYWORDS = {"$ref", "$dynamicRef", "$recursiveRef"}
_DATA_KEYWORDS = {"examples", "default", "const", "enum"}
_SCHEMA_MAP_KEYWORDS = {
    "$defs",
    "definitions",
    "dependencies",
    "dependentSchemas",
    "patternProperties",
    "properties",
}


def _validate_references_are_local(schema: Any) -> None:
    if isinstance(schema, Mapping):
        for key, value in schema.items():
            if key in _DATA_KEYWORDS:
                continue
            if key in _REFERENCE_KEYWORDS and isinstance(value, str) and not value.startswith("#"):
                raise ValueError(
                    "External JSON Schema references are not supported; use an in-document fragment instead."
                )
            if key in _SCHEMA_MAP_KEYWORDS and isinstance(value, Mapping):
                for subschema in value.values():
                    _validate_references_are_local(subschema)
            else:
                _validate_references_are_local(value)
    elif isinstance(schema, list):
        for value in schema:
            _validate_references_are_local(value)


@dataclass
class ValidateAdheresToSchema(ValidationStrategy):
    """
    Validates that a value adheres to a specified JSON schema.
    """

    schema: Mapping[str, Any]

    def validate(self, value: Any) -> None:
        """
        Validates the value against the JSON schema.

        :param value: The value to validate
        :raises ValueError: If the value does not adhere to the schema
        """

        if isinstance(value, str):
            try:
                value = json.loads(value)
            except json.JSONDecodeError as e:
                raise ValueError(f"Invalid JSON string: {value}") from e

        _validate_references_are_local(self.schema)

        try:
            jsonschema.validate(
                instance=value, schema=self.schema, registry=NO_EXTERNAL_SCHEMA_RETRIEVAL
            )
        except jsonschema.ValidationError as e:
            raise ValueError(f"JSON schema validation error: {e.message}")
