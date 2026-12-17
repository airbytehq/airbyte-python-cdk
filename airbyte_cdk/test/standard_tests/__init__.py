# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
'''FAST Airbyte Standard Tests

This module provides a set of base classes for declarative connector test suites.
The goal of this module is to provide a robust and extensible framework for testing Airbyte
connectors.

Example usage:

```python
# `test_airbyte_standards.py`
from airbyte_cdk.test import standard_tests

pytest_plugins = [
    "airbyte_cdk.test.standard_tests.pytest_hooks",
]


class TestSuiteSourcePokeAPI(standard_tests.DeclarativeSourceTestSuite):
    """Test suite for the source."""
```

Available test suites base classes:
- `DeclarativeSourceTestSuite`: A test suite for declarative sources.
- `SourceTestSuiteBase`: A test suite for sources.
- `DestinationTestSuiteBase`: A test suite for destinations.

`SourceTestSuiteBase.test_discover` checks the discovered catalog. Some of these checks are not
enforced yet: their problems are reported as a `DiscoveredCatalogWarning` and do not fail the
test. To make them fail, turn the warning into an error:

```bash
pytest -W error::airbyte_cdk.test.standard_tests.DiscoveredCatalogWarning
airbyte-cdk connector test --pytest-arg=-Werror::airbyte_cdk.test.standard_tests.DiscoveredCatalogWarning
```

The spec tests lint the spec in the same way: problems found by spec lints that are not enforced
yet are reported as a `SpecLintWarning`, which `-W error::...SpecLintWarning` also turns into a
failure.

`SourceTestSuiteBase.test_basic_read` likewise reports incomplete stream statuses as a
`StreamStatusWarning`, which `-W error::airbyte_cdk.test.standard_tests.StreamStatusWarning`
turns into a failure. It also checks the cursor state the read emits; problems found by checks
that are not enforced yet are reported as a `CursorStateWarning`.

'''

from airbyte_cdk.test.models.scenario import ConnectorTestScenario
from airbyte_cdk.test.standard_tests._catalog_checks import DiscoveredCatalogWarning
from airbyte_cdk.test.standard_tests._cursor_state_checks import CursorStateWarning
from airbyte_cdk.test.standard_tests._read_assertions import StreamStatusWarning
from airbyte_cdk.test.standard_tests._spec_lint import SpecLintWarning
from airbyte_cdk.test.standard_tests.connector_base import ConnectorTestSuiteBase
from airbyte_cdk.test.standard_tests.declarative_sources import (
    DeclarativeSourceTestSuite,
)
from airbyte_cdk.test.standard_tests.destination_base import DestinationTestSuiteBase
from airbyte_cdk.test.standard_tests.source_base import SourceTestSuiteBase

__all__ = [
    "ConnectorTestScenario",
    "ConnectorTestSuiteBase",
    "CursorStateWarning",
    "DeclarativeSourceTestSuite",
    "DestinationTestSuiteBase",
    "DiscoveredCatalogWarning",
    "SourceTestSuiteBase",
    "SpecLintWarning",
    "StreamStatusWarning",
]
