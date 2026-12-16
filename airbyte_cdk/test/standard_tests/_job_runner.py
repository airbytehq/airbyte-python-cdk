# Copyright (c) 2025 Airbyte, Inc., all rights reserved.
"""Job runner for Airbyte Standard Tests."""

import logging
import tempfile
import uuid
from dataclasses import asdict
from pathlib import Path
from typing import Any, Callable, Literal, Protocol, runtime_checkable

import meteorjson as orjson

from airbyte_cdk.models import (
    ConfiguredAirbyteCatalog,
)
from airbyte_cdk.test import entrypoint_wrapper
from airbyte_cdk.test.models import (
    ConnectorTestScenario,
)
from airbyte_cdk.test.standard_tests._assertions import assert_check_outcome


@runtime_checkable
class IConnector(Protocol):
    """A connector that can be run in a test scenario.

    Note: We currently use 'spec' to determine if we have a connector object.
    In the future, it would be preferred to leverage a 'launch' method instead,
    directly on the connector (which doesn't yet exist).
    """

    def spec(self, logger: logging.Logger) -> Any:
        """Connectors should have a `spec` method."""


def run_test_job(
    connector: IConnector | type[IConnector] | Callable[[], IConnector],
    verb: Literal["spec", "read", "check", "discover"],
    *,
    connector_root: Path,
    test_scenario: ConnectorTestScenario | None = None,
    catalog: ConfiguredAirbyteCatalog | dict[str, Any] | None = None,
    state: list[dict[str, Any]] | None = None,
    inspect_output: Callable[[entrypoint_wrapper.EntrypointOutput], None] | None = None,
) -> entrypoint_wrapper.EntrypointOutput:
    """Run a test scenario from provided CLI args and return the result.

    `state`, if given, is the input state of a `read`: a list of state messages, passed to the
    connector with `--state` as the platform passes it.

    `inspect_output`, if given, is called with the output before any assertion on it, so it
    runs whatever the outcome. The secret leak check uses it, since the assertions below
    print raw messages.
    """
    # Use default (empty) scenario if not provided:
    test_scenario = test_scenario or ConnectorTestScenario()

    if not connector:
        raise ValueError("Connector is required")

    if catalog and isinstance(catalog, ConfiguredAirbyteCatalog):
        # Convert the catalog to a dict if it's already a ConfiguredAirbyteCatalog.
        catalog = asdict(catalog)

    connector_obj: IConnector
    if isinstance(connector, type) or callable(connector):
        # If the connector is a class or a factory lambda, instantiate it.
        connector_obj = connector()
    elif isinstance(connector, IConnector):
        connector_obj = connector
    else:
        raise ValueError(
            f"Invalid connector input: {type(connector)}",
        )

    args: list[str] = [verb]
    config_dict = test_scenario.get_config_dict(
        empty_if_missing=True,
        connector_root=connector_root,
    )
    has_config = test_scenario.config_dict is not None or test_scenario.config_path is not None
    if verb != "spec" and (config_dict or has_config):
        # Write the config to a temp json file and pass the path to the file as an argument.
        config_path = (
            Path(tempfile.gettempdir()) / "airbyte-test" / f"temp_config_{uuid.uuid4().hex}.json"
        )
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(orjson.dumps(config_dict).decode())
        args += ["--config", str(config_path)]

    catalog_path: Path | None = None
    if verb not in ["discover", "check"]:
        # We need a catalog for read.
        if catalog:
            # Write the catalog to a temp json file and pass the path to the file as an argument.
            catalog_path = (
                Path(tempfile.gettempdir())
                / "airbyte-test"
                / f"temp_catalog_{uuid.uuid4().hex}.json"
            )
            catalog_path.parent.mkdir(parents=True, exist_ok=True)
            catalog_path.write_text(orjson.dumps(catalog).decode())
        elif test_scenario.configured_catalog_path:
            catalog_path = Path(test_scenario.configured_catalog_path)

        if catalog_path:
            args += ["--catalog", str(catalog_path)]

    if state is not None:
        if verb != "read":
            raise ValueError(f"Input state is only passed to `read`, not to `{verb}`.")
        state_path = (
            Path(tempfile.gettempdir()) / "airbyte-test" / f"temp_state_{uuid.uuid4().hex}.json"
        )
        state_path.parent.mkdir(parents=True, exist_ok=True)
        state_path.write_text(orjson.dumps(state).decode())
        args += ["--state", str(state_path)]

    # This is a bit of a hack because the source needs the catalog early.
    # Because it *also* can fail, we have to redundantly wrap it in a try/except block.

    result: entrypoint_wrapper.EntrypointOutput = entrypoint_wrapper._run_command(  # noqa: SLF001  # Non-public API
        source=connector_obj,  # type: ignore [arg-type]
        args=args,
        expected_outcome=test_scenario.expected_outcome,
    )
    if inspect_output:
        inspect_output(result)

    if verb == "check":
        # Unless the scenario declares `status: exception`, `check` is expected to report its
        # outcome as a CONNECTION_STATUS message, gracefully and without an exception. Any
        # uncaught error is surfaced as-is (mirroring `raise_if_errors` on the Docker path), and
        # the reported status is then validated with the same assertion as the Docker-based test
        # suite so that both paths enforce the same expectations.
        if result.errors and not test_scenario.expected_outcome.expect_exception():
            raise result.as_exception()

        assert_check_outcome(
            check_result=result,
            expected_outcome=test_scenario.expected_outcome,
            connector_name=connector_root.absolute().name,
        )
        return result

    if result.errors and test_scenario.expected_outcome.expect_success():
        raise result.as_exception()

    # For all other verbs, we assert check that an exception is raised (or not).
    if test_scenario.expected_outcome.expect_exception():
        if not result.errors:
            raise AssertionError("Expected exception but got none.")

        return result

    if test_scenario.expected_outcome.expect_success():
        assert not result.errors, (
            f"Test job failed with {len(result.errors)} error(s): \n"
            + result.get_formatted_error_message()
        )

    return result
