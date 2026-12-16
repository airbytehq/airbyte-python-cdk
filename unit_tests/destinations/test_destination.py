#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#

import argparse
import io
import json
import logging
import socket
from os import PathLike
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Union
from unittest.mock import ANY

import orjson
import pytest
import requests
from requests import Session
from urllib3.util import connection

from airbyte_cdk.destinations import Destination
from airbyte_cdk.destinations import destination as destination_module
from airbyte_cdk.logger import AirbyteLogFormatter
from airbyte_cdk.models import (
    AirbyteCatalog,
    AirbyteConnectionStatus,
    AirbyteMessage,
    AirbyteMessageSerializer,
    AirbyteRecordMessage,
    AirbyteStateMessage,
    AirbyteStream,
    ConfiguredAirbyteCatalog,
    ConfiguredAirbyteCatalogSerializer,
    ConfiguredAirbyteStream,
    ConnectorSpecification,
    DestinationSyncMode,
    FailureType,
    Status,
    SyncMode,
    Type,
)
from airbyte_cdk.utils.airbyte_secrets_utils import update_secrets
from airbyte_cdk.utils.outbound_request_filter import (
    _reset_request_filter_policy_for_testing,
    log_refused_outbound_request,
)
from airbyte_cdk.utils.traced_exception import AirbyteTracedException

_ORIGINAL_SESSION_SEND = Session.send
_ORIGINAL_CREATE_CONNECTION = connection.create_connection
_FILTER_ENV_VARS = (
    "DEPLOYMENT_MODE",
    "AIRBYTE_EDITION",
    "HTTPS_PROXY",
    "https_proxy",
    "HTTP_PROXY",
    "http_proxy",
    "ALL_PROXY",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
    "AIRBYTE_SSRF_DENY_HOSTS",
    "AIRBYTE_SSRF_DENY_HOST_SUFFIXES",
    "AIRBYTE_SSRF_DENY_CIDRS",
)


@pytest.fixture(autouse=True)
def reset_process_filter(monkeypatch):
    for var in _FILTER_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AIRBYTE_EDITION", "COMMUNITY")
    monkeypatch.setattr(Session, "send", _ORIGINAL_SESSION_SEND)
    monkeypatch.setattr(connection, "create_connection", _ORIGINAL_CREATE_CONNECTION)
    _reset_request_filter_policy_for_testing()
    yield
    monkeypatch.setattr(Session, "send", _ORIGINAL_SESSION_SEND)
    monkeypatch.setattr(connection, "create_connection", _ORIGINAL_CREATE_CONNECTION)
    _reset_request_filter_policy_for_testing()
    update_secrets([])


@pytest.fixture(name="destination")
def destination_fixture(mocker) -> Destination:
    # Wipe the internal list of abstract methods to allow instantiating the abstract class without implementing its abstract methods
    mocker.patch("airbyte_cdk.destinations.Destination.__abstractmethods__", set())
    # Mypy yells at us because we're init'ing an abstract class
    return Destination()  # type: ignore


class TestArgParsing:
    @pytest.mark.parametrize(
        ("arg_list", "expected_output"),
        [
            (["spec"], {"command": "spec"}),
            (["check", "--config", "bogus_path/"], {"command": "check", "config": "bogus_path/"}),
            (
                ["write", "--config", "config_path1", "--catalog", "catalog_path1"],
                {"command": "write", "config": "config_path1", "catalog": "catalog_path1"},
            ),
        ],
    )
    def test_successful_parse(
        self, arg_list: List[str], expected_output: Mapping[str, Any], destination: Destination
    ):
        parsed_args = vars(destination.parse_args(arg_list))
        assert parsed_args == expected_output, (
            f"Expected parsing {arg_list} to return parsed args {expected_output} but instead found {parsed_args}"
        )

    @pytest.mark.parametrize(
        ("arg_list"),
        [
            # Invalid commands
            ([]),
            (["not-a-real-command"]),
            ([""]),
            # Incorrect parameters
            (["spec", "--config", "path"]),
            (["check"]),
            (["check", "--catalog", "path"]),
            (["check", "path"]),
        ],
    )
    def test_failed_parse(self, arg_list: List[str], destination: Destination):
        # We use BaseException because it encompasses SystemExit (raised by failed parsing) and other exceptions (raised by additional semantic
        # checks)
        with pytest.raises(BaseException):
            destination.parse_args(arg_list)


def _state(state: Dict[str, Any]) -> AirbyteStateMessage:
    return AirbyteStateMessage(data=state)


def _record(stream: str, data: Dict[str, Any]) -> AirbyteRecordMessage:
    return AirbyteRecordMessage(stream=stream, data=data, emitted_at=0)


def _spec(schema: Dict[str, Any]) -> ConnectorSpecification:
    return ConnectorSpecification(connectionSpecification=schema)


def write_file(path: PathLike, content: Union[str, Mapping]):
    content = json.dumps(content) if isinstance(content, Mapping) else content
    with open(path, "w") as f:
        f.write(content)


def _wrapped(
    msg: Union[
        AirbyteRecordMessage,
        AirbyteStateMessage,
        AirbyteCatalog,
        ConnectorSpecification,
        AirbyteConnectionStatus,
    ],
) -> AirbyteMessage:
    if isinstance(msg, AirbyteRecordMessage):
        return AirbyteMessage(type=Type.RECORD, record=msg)
    elif isinstance(msg, AirbyteStateMessage):
        return AirbyteMessage(type=Type.STATE, state=msg)
    elif isinstance(msg, AirbyteCatalog):
        return AirbyteMessage(type=Type.CATALOG, catalog=msg)
    elif isinstance(msg, AirbyteConnectionStatus):
        return AirbyteMessage(type=Type.CONNECTION_STATUS, connectionStatus=msg)
    elif isinstance(msg, ConnectorSpecification):
        return AirbyteMessage(type=Type.SPEC, spec=msg)
    else:
        raise Exception(f"Invalid Airbyte Message: {msg}")


class OrderedIterableMatcher(Iterable):
    """
    A class whose purpose is to verify equality of one iterable object against another
    in an ordered fashion
    """

    def attempt_consume(self, iterator) -> Any | None:
        try:
            return next(iterator)
        except StopIteration:
            return None

    def __iter__(self):
        return iter(self.iterable)

    def __init__(self, iterable: Iterable) -> None:
        self.iterable = iterable

    def __eq__(self, other):
        if not isinstance(other, Iterable):
            return False

        return list(self) == list(other)


class TestRun:
    def test_run_initializes_exception_handler(
        self,
        mocker,
        destination: Destination,
    ) -> None:
        mocker.patch.object(destination_module, "init_uncaught_exception_handler")
        mocker.patch.object(destination, "parse_args")
        mocker.patch.object(destination, "run_cmd")
        destination.run(["dummy"])
        destination_module.init_uncaught_exception_handler.assert_called_once_with(
            destination_module.logger
        )

    def test_run_spec(
        self,
        mocker,
        destination: Destination,
    ) -> None:
        args = {"command": "spec"}
        parsed_args = argparse.Namespace(**args)

        expected_spec = ConnectorSpecification(
            connectionSpecification={"json_schema": {"prop": "value"}}
        )
        mocker.patch.object(destination, "spec", return_value=expected_spec, autospec=True)

        spec_message = next(iter(destination.run_cmd(parsed_args)))

        # Mypy doesn't understand magicmock so it thinks spec doesn't have assert_called_once attr
        destination.spec.assert_called_once()  # type: ignore

        # verify the output of spec was returned
        assert spec_message == _wrapped(expected_spec)

    def test_run_check(self, mocker, destination: Destination, tmp_path):
        file_path = tmp_path / "config.json"
        dummy_config = {"user": "sherif"}
        write_file(file_path, dummy_config)
        args = {"command": "check", "config": file_path}

        parsed_args = argparse.Namespace(**args)
        destination.run_cmd(parsed_args)
        spec_msg = ConnectorSpecification(connectionSpecification={})
        mocker.patch.object(destination, "spec", return_value=spec_msg)
        validate_mock = mocker.patch(
            "airbyte_cdk.destinations.destination.check_config_against_spec_or_exit"
        )
        expected_check_result = AirbyteConnectionStatus(status=Status.SUCCEEDED)
        mocker.patch.object(destination, "check", return_value=expected_check_result, autospec=True)

        returned_check_result = next(iter(destination.run_cmd(parsed_args)))
        # verify method call with the correct params
        # Affirm to Mypy that this is indeed a method on this mock
        destination.check.assert_called_once()  # type: ignore
        # Affirm to Mypy that this is indeed a method on this mock
        destination.check.assert_called_with(logger=ANY, config=dummy_config)  # type: ignore
        # Check if config validation has been called
        validate_mock.assert_called_with(dummy_config, spec_msg)

        # verify output was correct
        assert returned_check_result == _wrapped(expected_check_result)

    def test_run_check_with_invalid_config(
        self,
        mocker,
        destination: Destination,
        tmp_path: Path,
    ) -> None:
        file_path = tmp_path / "config.json"
        invalid_config = {"not": "valid"}
        write_file(file_path, invalid_config)
        args = {"command": "check", "config": file_path}

        parsed_args = argparse.Namespace(**args)
        destination.run_cmd(parsed_args)

        spec = {"type": "integer"}
        spec_msg = ConnectorSpecification(connectionSpecification=spec)

        mocker.patch.object(destination, "spec", return_value=spec_msg)

        # validation against spec happens first, so this should not be reached
        mocker.patch.object(destination, "check")

        returned_check_result = next(iter(destination.run_cmd(parsed_args)))

        destination.spec.assert_called_once()  # type: ignore

        # config validation against spec happens first, so this should not be reached
        destination.check.assert_not_called()  # type: ignore

        # verify output was correct
        assert isinstance(returned_check_result, AirbyteMessage)
        assert returned_check_result.type == Type.CONNECTION_STATUS
        assert returned_check_result.connectionStatus.status == Status.FAILED
        # the specific phrasing is not relevant, so only check for the keywords
        assert "validation error" in returned_check_result.connectionStatus.message

    def test_run_check_masks_secrets_in_the_config_validation_error(
        self,
        mocker,
        destination: Destination,
        tmp_path: Path,
    ) -> None:
        file_path = tmp_path / "config.json"
        write_file(file_path, {"password": "abcd1234"})
        spec = {
            "type": "object",
            "properties": {
                "password": {"type": "string", "pattern": "^[a-z]+$", "airbyte_secret": True}
            },
        }
        mocker.patch.object(
            destination, "spec", return_value=ConnectorSpecification(connectionSpecification=spec)
        )
        mocker.patch.object(destination, "check")

        try:
            parsed_args = argparse.Namespace(command="check", config=file_path)
            returned_check_result = next(iter(destination.run_cmd(parsed_args)))
        finally:
            update_secrets([])

        destination.check.assert_not_called()  # type: ignore
        message = returned_check_result.connectionStatus.message
        assert message.startswith("Config validation error:")
        assert "abcd1234" not in message
        assert "****" in message

    def test_run_write(self, mocker, destination: Destination, tmp_path, monkeypatch):
        config_path, dummy_config = tmp_path / "config.json", {"user": "sherif"}
        write_file(config_path, dummy_config)

        dummy_catalog = ConfiguredAirbyteCatalog(
            streams=[
                ConfiguredAirbyteStream(
                    stream=AirbyteStream(
                        name="mystream",
                        json_schema={"type": "object"},
                        supported_sync_modes=[SyncMode.full_refresh],
                    ),
                    sync_mode=SyncMode.full_refresh,
                    destination_sync_mode=DestinationSyncMode.overwrite,
                )
            ]
        )
        catalog_path = tmp_path / "catalog.json"
        write_file(catalog_path, ConfiguredAirbyteCatalogSerializer.dump(dummy_catalog))

        args = {"command": "write", "config": config_path, "catalog": catalog_path}
        parsed_args = argparse.Namespace(**args)

        expected_write_result = [_wrapped(_state({"k1": "v1"})), _wrapped(_state({"k2": "v2"}))]
        mocker.patch.object(
            destination,
            "write",
            return_value=iter(expected_write_result),
            autospec=True,  # convert to iterator to mimic real usage
        )
        spec_msg = ConnectorSpecification(connectionSpecification={})
        mocker.patch.object(destination, "spec", return_value=spec_msg)
        validate_mock = mocker.patch(
            "airbyte_cdk.destinations.destination.check_config_against_spec_or_exit"
        )
        # mock input is a record followed by some state messages
        mocked_input: List[AirbyteMessage] = [
            _wrapped(_record("s1", {"k1": "v1"})),
            *expected_write_result,
        ]
        mocked_stdin_string = "\n".join(
            [
                orjson.dumps(AirbyteMessageSerializer.dump(record)).decode()
                for record in mocked_input
            ]
        )
        mocked_stdin_string += "\n add this non-serializable string to verify the destination does not break on malformed input"
        mocked_stdin = io.TextIOWrapper(io.BytesIO(bytes(mocked_stdin_string, "utf-8")))

        monkeypatch.setattr("sys.stdin", mocked_stdin)

        returned_write_result = list(destination.run_cmd(parsed_args))
        # verify method call with the correct params
        # Affirm to Mypy that call_count is indeed a method on this mock
        destination.write.assert_called_once()  # type: ignore
        # Affirm to Mypy that call_count is indeed a method on this mock
        destination.write.assert_called_with(  # type: ignore
            config=dummy_config,
            configured_catalog=dummy_catalog,
            # Stdin is internally consumed as a generator so we use a custom matcher
            # that iterates over two iterables to check equality
            input_messages=OrderedIterableMatcher(mocked_input),
        )
        # Check if config validation has been called
        validate_mock.assert_called_with(dummy_config, spec_msg)

        # verify output was correct
        assert returned_write_result == expected_write_result

    @pytest.mark.parametrize("args", [{}, {"command": "fake"}])
    def test_run_cmd_with_incorrect_args_fails(self, args, destination: Destination):
        with pytest.raises(Exception):
            list(destination.run_cmd(parsed_args=argparse.Namespace(**args)))


class _StubHttpDestination(Destination):
    """Stub destination whose `check` and `write` issue `requests.get` without catching filter errors."""

    def spec(self, logger: logging.Logger) -> ConnectorSpecification:
        return ConnectorSpecification(
            connectionSpecification={
                "type": "object",
                "properties": {
                    "url": {"type": "string"},
                    "api_key": {"type": "string", "airbyte_secret": True},
                },
                "required": ["url"],
            }
        )

    def check(self, logger: logging.Logger, config: Mapping[str, Any]) -> AirbyteConnectionStatus:
        requests.get(config["url"], timeout=1)
        return AirbyteConnectionStatus(status=Status.SUCCEEDED)

    def write(
        self,
        config: Mapping[str, Any],
        configured_catalog: ConfiguredAirbyteCatalog,
        input_messages: Iterable[AirbyteMessage],
    ) -> Iterable[AirbyteMessage]:
        requests.get(config["url"], timeout=1)
        yield from ()


def _dummy_catalog_file(tmp_path: Path) -> Path:
    catalog = ConfiguredAirbyteCatalog(
        streams=[
            ConfiguredAirbyteStream(
                stream=AirbyteStream(
                    name="mystream",
                    json_schema={"type": "object"},
                    supported_sync_modes=[SyncMode.full_refresh],
                ),
                sync_mode=SyncMode.full_refresh,
                destination_sync_mode=DestinationSyncMode.overwrite,
            )
        ]
    )
    catalog_path = tmp_path / "catalog.json"
    write_file(catalog_path, ConfiguredAirbyteCatalogSerializer.dump(catalog))
    return catalog_path


def _addrinfo(ip: str, port: int = 443) -> list[tuple[int, int, int, str, tuple[str, int]]]:
    return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (ip, port))]


class TestOutboundRequestFilter:
    @pytest.mark.parametrize(
        ("env_var", "env_val"),
        [("AIRBYTE_EDITION", "CLOUD"), ("AIRBYTE_EDITION", "cloud")],
    )
    @pytest.mark.parametrize("command", ["spec", "check", "write"])
    def test_cloud_installs_filter_for_every_command(
        self,
        env_var: str,
        env_val: str,
        command: str,
        mocker,
        destination: Destination,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(env_var, env_val)
        spy = mocker.spy(destination_module, "init_internal_request_filter")
        mocker.patch.object(
            destination, "spec", return_value=ConnectorSpecification(connectionSpecification={})
        )
        mocker.patch.object(
            destination,
            "check",
            return_value=AirbyteConnectionStatus(status=Status.SUCCEEDED),
        )
        mocker.patch.object(destination, "write", return_value=iter([]))

        config_path = tmp_path / "config.json"
        write_file(config_path, {})
        if command == "spec":
            parsed_args = argparse.Namespace(command="spec")
        elif command == "check":
            parsed_args = argparse.Namespace(command="check", config=str(config_path))
        else:
            catalog_path = _dummy_catalog_file(tmp_path)
            monkeypatch.setattr("sys.stdin", io.TextIOWrapper(io.BytesIO(b""), encoding="utf-8"))
            parsed_args = argparse.Namespace(
                command="write", config=str(config_path), catalog=str(catalog_path)
            )

        list(destination.run_cmd(parsed_args))

        spy.assert_called_once()
        assert spy.call_args.kwargs["deny_observer"] is log_refused_outbound_request

    @pytest.mark.parametrize("command", ["spec", "check", "write"])
    def test_non_cloud_does_not_install_filter(
        self,
        command: str,
        mocker,
        destination: Destination,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        spy = mocker.spy(destination_module, "init_internal_request_filter")
        mocker.patch.object(
            destination, "spec", return_value=ConnectorSpecification(connectionSpecification={})
        )
        mocker.patch.object(
            destination,
            "check",
            return_value=AirbyteConnectionStatus(status=Status.SUCCEEDED),
        )
        mocker.patch.object(destination, "write", return_value=iter([]))

        config_path = tmp_path / "config.json"
        write_file(config_path, {})
        if command == "spec":
            parsed_args = argparse.Namespace(command="spec")
        elif command == "check":
            parsed_args = argparse.Namespace(command="check", config=str(config_path))
        else:
            catalog_path = _dummy_catalog_file(tmp_path)
            monkeypatch.setattr("sys.stdin", io.TextIOWrapper(io.BytesIO(b""), encoding="utf-8"))
            parsed_args = argparse.Namespace(
                command="write", config=str(config_path), catalog=str(catalog_path)
            )

        list(destination.run_cmd(parsed_args))

        spy.assert_not_called()

    @pytest.mark.parametrize(
        ("env_var", "env_val"),
        [("AIRBYTE_EDITION", "CLOUD"), ("AIRBYTE_EDITION", "cloud")],
    )
    def test_cloud_check_refuses_loopback_address_before_connecting(
        self,
        env_var: str,
        env_val: str,
        mocker,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(env_var, env_val)
        dial = mocker.patch.object(connection, "create_connection")
        dest = _StubHttpDestination()
        config_path = tmp_path / "loopback.json"
        write_file(config_path, {"url": "https://127.0.0.1/"})

        messages = list(dest.run_cmd(argparse.Namespace(command="check", config=str(config_path))))

        assert [m.type for m in messages] == [Type.TRACE, Type.CONNECTION_STATUS]
        assert messages[0].trace is not None
        assert messages[0].trace.error is not None
        assert messages[0].trace.error.failure_type == FailureType.config_error
        assert messages[1].connectionStatus is not None
        assert messages[1].connectionStatus.status == Status.FAILED
        dial.assert_not_called()

    def test_cloud_check_refuses_metadata_address_before_connecting(
        self,
        mocker,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("AIRBYTE_EDITION", "CLOUD")
        mocker.patch(
            "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
            return_value=_addrinfo("169.254.169.254"),
        )
        dial = mocker.patch.object(connection, "create_connection")
        dest = _StubHttpDestination()
        config_path = tmp_path / "metadata.json"
        write_file(config_path, {"url": "https://metadata.example/"})

        messages = list(dest.run_cmd(argparse.Namespace(command="check", config=str(config_path))))

        assert [m.type for m in messages] == [Type.TRACE, Type.CONNECTION_STATUS]
        assert messages[0].trace is not None
        assert messages[0].trace.error is not None
        assert messages[0].trace.error.failure_type == FailureType.config_error
        assert messages[1].connectionStatus is not None
        assert messages[1].connectionStatus.status == Status.FAILED
        dial.assert_not_called()

    def test_cloud_check_refuses_http_on_public_host_before_connecting(
        self,
        mocker,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("AIRBYTE_EDITION", "CLOUD")
        mocker.patch(
            "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
            return_value=_addrinfo("8.8.8.8", 80),
        )
        dial = mocker.patch.object(connection, "create_connection")
        dest = _StubHttpDestination()
        config_path = tmp_path / "http.json"
        write_file(config_path, {"url": "http://target.example/"})

        messages = list(dest.run_cmd(argparse.Namespace(command="check", config=str(config_path))))

        assert [m.type for m in messages] == [Type.TRACE, Type.CONNECTION_STATUS]
        assert messages[0].trace is not None
        assert messages[0].trace.error is not None
        assert messages[0].trace.error.failure_type == FailureType.config_error
        assert messages[0].trace.error.message.startswith("Invalid Protocol Scheme")
        assert messages[1].connectionStatus is not None
        assert messages[1].connectionStatus.status == Status.FAILED
        assert messages[1].connectionStatus.message is not None
        assert messages[1].connectionStatus.message.startswith("Invalid Protocol Scheme")
        dial.assert_not_called()

    def test_cloud_check_applies_deny_list_policy_and_logs_warning(
        self,
        mocker,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setenv("AIRBYTE_EDITION", "CLOUD")
        monkeypatch.setenv("AIRBYTE_SSRF_DENY_HOSTS", "denied.example")
        mocker.patch(
            "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
            return_value=_addrinfo("8.8.8.8"),
        )
        dial = mocker.patch.object(connection, "create_connection")
        dest = _StubHttpDestination()
        config_path = tmp_path / "denied.json"
        write_file(config_path, {"url": "https://denied.example/"})

        with caplog.at_level(logging.WARNING, logger="airbyte"):
            messages = list(
                dest.run_cmd(argparse.Namespace(command="check", config=str(config_path)))
            )

        assert [m.type for m in messages] == [Type.TRACE, Type.CONNECTION_STATUS]
        assert messages[0].trace is not None
        assert messages[0].trace.error is not None
        assert messages[0].trace.error.failure_type == FailureType.config_error
        assert messages[1].connectionStatus is not None
        assert messages[1].connectionStatus.status == Status.FAILED
        dial.assert_not_called()

        warning_messages = [
            record.getMessage() for record in caplog.records if record.levelno == logging.WARNING
        ]
        assert warning_messages == [
            "Outbound request refused: hostname other_policy, scheme https, port 443, rule denied.example"
        ]

    def test_run_check_reraises_non_config_traced_exception(
        self,
        mocker,
        destination: Destination,
        tmp_path: Path,
    ) -> None:
        config_path = tmp_path / "config.json"
        write_file(config_path, {})
        mocker.patch.object(
            destination, "spec", return_value=ConnectorSpecification(connectionSpecification={})
        )
        mocker.patch.object(
            destination,
            "check",
            side_effect=AirbyteTracedException(
                internal_message="boom",
                message="unexpected error",
                failure_type=FailureType.system_error,
            ),
        )

        gen = destination.run_cmd(argparse.Namespace(command="check", config=str(config_path)))
        trace_msg = next(iter(gen))
        assert trace_msg.type == Type.TRACE
        with pytest.raises(AirbyteTracedException):
            next(iter(gen))

    def test_run_check_masks_secrets_in_invalid_schema_trace_and_status(
        self,
        mocker,
        tmp_path: Path,
    ) -> None:
        dest = _StubHttpDestination()
        mocker.patch.object(
            dest,
            "check",
            side_effect=lambda _logger, cfg: requests.get(
                f"ftp://files.example/upload?key={cfg['api_key']}", timeout=1
            ),
        )
        config_path = tmp_path / "config.json"
        write_file(config_path, {"url": "https://files.example/", "api_key": "abcd1234"})

        messages = list(dest.run_cmd(argparse.Namespace(command="check", config=str(config_path))))

        assert [m.type for m in messages] == [Type.TRACE, Type.CONNECTION_STATUS]
        trace_error = messages[0].trace.error
        assert trace_error is not None
        assert trace_error.failure_type == FailureType.config_error
        assert "No connection adapters" in trace_error.message
        assert "abcd1234" not in trace_error.message
        assert "abcd1234" not in (trace_error.internal_message or "")
        assert "abcd1234" not in (trace_error.stack_trace or "")
        assert messages[1].connectionStatus is not None
        assert messages[1].connectionStatus.status == Status.FAILED
        assert "No connection adapters" in (messages[1].connectionStatus.message or "")
        assert "abcd1234" not in (messages[1].connectionStatus.message or "")

    def test_run_check_masks_secrets_in_traced_exception_trace(
        self,
        mocker,
        tmp_path: Path,
    ) -> None:
        dest = _StubHttpDestination()
        mocker.patch.object(
            dest,
            "check",
            side_effect=lambda _logger, cfg: (_ for _ in ()).throw(
                AirbyteTracedException(
                    message=f"bad credentials: {cfg['api_key']}",
                    internal_message=f"detail: {cfg['api_key']}",
                    failure_type=FailureType.config_error,
                )
            ),
        )
        config_path = tmp_path / "config.json"
        write_file(config_path, {"url": "https://target.example/", "api_key": "abcd1234"})

        messages = list(dest.run_cmd(argparse.Namespace(command="check", config=str(config_path))))

        assert [m.type for m in messages] == [Type.TRACE, Type.CONNECTION_STATUS]
        trace_error = messages[0].trace.error
        assert trace_error is not None
        assert trace_error.failure_type == FailureType.config_error
        assert "abcd1234" not in trace_error.message
        assert "abcd1234" not in (trace_error.internal_message or "")
        assert "abcd1234" not in (messages[1].connectionStatus.message or "")

    def test_refusal_warning_masks_registered_secret_when_formatted(
        self,
        mocker,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setenv("AIRBYTE_EDITION", "CLOUD")
        monkeypatch.setenv("AIRBYTE_SSRF_DENY_HOSTS", "abcd1234.example")
        mocker.patch(
            "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
            return_value=_addrinfo("8.8.8.8"),
        )
        dest = _StubHttpDestination()
        config_path = tmp_path / "config.json"
        write_file(config_path, {"url": "https://abcd1234.example/", "api_key": "abcd1234"})

        with caplog.at_level(logging.WARNING, logger="airbyte"):
            messages = list(
                dest.run_cmd(argparse.Namespace(command="check", config=str(config_path)))
            )

        assert messages[-1].connectionStatus is not None
        assert messages[-1].connectionStatus.status == Status.FAILED

        warning_records = [record for record in caplog.records if record.levelno == logging.WARNING]
        assert len(warning_records) == 1
        formatted = AirbyteLogFormatter("%(message)s").format(warning_records[0])
        assert "Outbound request refused:" in formatted
        assert "rule ****.example" in formatted
        assert "abcd1234" not in formatted

    def test_cloud_check_refuses_configured_proxy_as_config_error(
        self,
        mocker,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("AIRBYTE_EDITION", "CLOUD")
        monkeypatch.setenv("HTTPS_PROXY", "https://proxy.example:8443")
        mocker.patch(
            "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
            return_value=_addrinfo("8.8.8.8"),
        )
        dial = mocker.patch.object(connection, "create_connection")
        dest = _StubHttpDestination()
        config_path = tmp_path / "proxy.json"
        write_file(config_path, {"url": "https://target.example/"})

        messages = list(dest.run_cmd(argparse.Namespace(command="check", config=str(config_path))))

        assert [m.type for m in messages] == [Type.TRACE, Type.CONNECTION_STATUS]
        assert messages[0].trace is not None
        assert messages[0].trace.error is not None
        assert messages[0].trace.error.failure_type == FailureType.config_error
        assert "direct connection" in messages[0].trace.error.message
        assert messages[1].connectionStatus is not None
        assert messages[1].connectionStatus.status == Status.FAILED
        assert "direct connection" in (messages[1].connectionStatus.message or "")
        dial.assert_not_called()

    @pytest.mark.parametrize(
        ("url", "proxy"),
        [
            ("http://target.example/", None),
            ("https://target.example/", "https://proxy.example:8443"),
        ],
    )
    def test_cloud_write_refuses_http_and_proxy_as_config_error(
        self,
        url: str,
        proxy: str | None,
        mocker,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("AIRBYTE_EDITION", "CLOUD")
        if proxy is not None:
            monkeypatch.setenv("HTTPS_PROXY", proxy)
        mocker.patch(
            "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
            return_value=_addrinfo("8.8.8.8"),
        )
        dial = mocker.patch.object(connection, "create_connection")
        dest = _StubHttpDestination()
        config_path = tmp_path / "write_config.json"
        write_file(config_path, {"url": url})
        catalog_path = _dummy_catalog_file(tmp_path)
        monkeypatch.setattr("sys.stdin", io.TextIOWrapper(io.BytesIO(b""), encoding="utf-8"))

        with pytest.raises(AirbyteTracedException) as exc_info:
            list(
                dest.run_cmd(
                    argparse.Namespace(
                        command="write",
                        config=str(config_path),
                        catalog=str(catalog_path),
                    )
                )
            )

        assert exc_info.value.failure_type == FailureType.config_error
        dial.assert_not_called()

    def test_run_check_preserves_unrelated_proxy_error(
        self,
        mocker,
        destination: Destination,
        tmp_path: Path,
    ) -> None:
        config_path = tmp_path / "config.json"
        write_file(config_path, {})
        mocker.patch.object(
            destination, "spec", return_value=ConnectorSpecification(connectionSpecification={})
        )
        mocker.patch.object(
            destination,
            "check",
            side_effect=requests.exceptions.ProxyError("upstream proxy connection reset"),
        )

        with pytest.raises(requests.exceptions.ProxyError, match="upstream proxy connection reset"):
            list(destination.run_cmd(argparse.Namespace(command="check", config=str(config_path))))
