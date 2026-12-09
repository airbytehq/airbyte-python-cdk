#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#

import argparse
import io
import json
import logging
import socket
import threading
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
    log_refused_destination,
)
from airbyte_cdk.utils.traced_exception import AirbyteTracedException

_ORIGINAL_SESSION_SEND = Session.send
_ORIGINAL_CREATE_CONNECTION = connection.create_connection


@pytest.fixture(autouse=True)
def reset_process_filter(monkeypatch):
    monkeypatch.setattr(Session, "send", _ORIGINAL_SESSION_SEND)
    monkeypatch.setattr(connection, "create_connection", _ORIGINAL_CREATE_CONNECTION)
    _reset_request_filter_policy_for_testing()
    yield
    monkeypatch.setattr(Session, "send", _ORIGINAL_SESSION_SEND)
    monkeypatch.setattr(connection, "create_connection", _ORIGINAL_CREATE_CONNECTION)
    _reset_request_filter_policy_for_testing()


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
    """Stub destination whose `check` issues `requests.get` without catching filter errors."""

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
        yield from ()


def _start_local_tcp_listener() -> tuple[
    socket.socket, int, list[tuple[str, int]], threading.Event
]:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(("127.0.0.1", 0))
    server.listen(5)
    server.settimeout(0.05)
    port = server.getsockname()[1]
    accepted: list[tuple[str, int]] = []
    stop_event = threading.Event()

    def _accept_loop() -> None:
        while not stop_event.is_set():
            try:
                conn, addr = server.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            accepted.append(addr)
            conn.close()

    thread = threading.Thread(target=_accept_loop, daemon=True)
    thread.start()
    return server, port, accepted, stop_event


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


class TestOutboundRequestFilter:
    @pytest.mark.parametrize("command", ["spec", "check", "write"])
    def test_cloud_installs_filter_for_every_command(
        self,
        command: str,
        mocker,
        destination: Destination,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DEPLOYMENT_MODE", "CLOUD")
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
        assert spy.call_args.kwargs["deny_observer"] is log_refused_destination

    @pytest.mark.parametrize("command", ["spec", "check", "write"])
    def test_non_cloud_does_not_install_filter(
        self,
        command: str,
        mocker,
        destination: Destination,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.delenv("DEPLOYMENT_MODE", raising=False)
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

    def test_cloud_check_refuses_loopback_metadata_and_http_before_connecting(
        self,
        mocker,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DEPLOYMENT_MODE", "CLOUD")
        dest = _StubHttpDestination()
        server, port, accepted, stop_event = _start_local_tcp_listener()
        try:
            # 1) https://127.0.0.1:<port>/ against a real local listener
            config_path = tmp_path / "loopback.json"
            write_file(config_path, {"url": f"https://127.0.0.1:{port}/"})
            messages = list(
                dest.run_cmd(argparse.Namespace(command="check", config=str(config_path)))
            )
            assert [m.type for m in messages] == [Type.TRACE, Type.CONNECTION_STATUS]
            assert messages[0].trace is not None
            assert messages[0].trace.error is not None
            assert messages[0].trace.error.failure_type == FailureType.config_error
            assert messages[1].connectionStatus is not None
            assert messages[1].connectionStatus.status == Status.FAILED
            assert accepted == []

            # 2) Hostname resolving to 169.254.169.254
            mocker.patch(
                "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
                return_value=[
                    (
                        socket.AF_INET,
                        socket.SOCK_STREAM,
                        socket.IPPROTO_TCP,
                        "",
                        ("169.254.169.254", 443),
                    )
                ],
            )
            metadata_config_path = tmp_path / "metadata.json"
            write_file(metadata_config_path, {"url": "https://metadata.example/"})
            messages = list(
                dest.run_cmd(argparse.Namespace(command="check", config=str(metadata_config_path)))
            )
            assert [m.type for m in messages] == [Type.TRACE, Type.CONNECTION_STATUS]
            assert messages[0].trace is not None
            assert messages[0].trace.error is not None
            assert messages[0].trace.error.failure_type == FailureType.config_error
            assert messages[1].connectionStatus is not None
            assert messages[1].connectionStatus.status == Status.FAILED
            assert accepted == []

            # 3) Plain http:// URL
            http_config_path = tmp_path / "http.json"
            write_file(http_config_path, {"url": f"http://127.0.0.1:{port}/"})
            messages = list(
                dest.run_cmd(argparse.Namespace(command="check", config=str(http_config_path)))
            )
            assert [m.type for m in messages] == [Type.TRACE, Type.CONNECTION_STATUS]
            assert messages[0].trace is not None
            assert messages[0].trace.error is not None
            assert messages[0].trace.error.failure_type == FailureType.config_error
            assert messages[1].connectionStatus is not None
            assert messages[1].connectionStatus.status == Status.FAILED
            assert accepted == []
        finally:
            stop_event.set()
            server.close()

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

    def test_refusal_logs_single_warning_without_config_secrets(
        self,
        mocker,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setenv("DEPLOYMENT_MODE", "CLOUD")
        dest = _StubHttpDestination()
        secret = "super-secret-api-key-98765"
        config_path = tmp_path / "secret_config.json"
        write_file(config_path, {"url": "https://127.0.0.1/", "api_key": secret})

        try:
            with caplog.at_level(logging.WARNING, logger="airbyte"):
                messages = list(
                    dest.run_cmd(argparse.Namespace(command="check", config=str(config_path)))
                )
        finally:
            update_secrets([])

        assert messages[-1].connectionStatus is not None
        assert messages[-1].connectionStatus.status == Status.FAILED

        warning_records = [record for record in caplog.records if record.levelno == logging.WARNING]
        assert len(warning_records) == 1
        warning_text = warning_records[0].getMessage()
        assert "Outbound request refused:" in warning_text
        assert "127.0.0.1" in warning_text
        assert secret not in warning_text

    def test_cloud_check_refuses_configured_proxy_as_config_error(
        self,
        mocker,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DEPLOYMENT_MODE", "CLOUD")
        monkeypatch.setenv("HTTPS_PROXY", "https://proxy.example:8443")
        mocker.patch(
            "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
            return_value=[
                (
                    socket.AF_INET,
                    socket.SOCK_STREAM,
                    socket.IPPROTO_TCP,
                    "",
                    ("8.8.8.8", 443),
                )
            ],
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
        assert messages[1].connectionStatus is not None
        assert messages[1].connectionStatus.status == Status.FAILED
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
