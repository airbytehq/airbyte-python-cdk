#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#


import json
import subprocess
import sys

import pytest

from airbyte_cdk.exception_handler import (
    assemble_uncaught_exception,
    generate_failed_streams_error_message,
)
from airbyte_cdk.models import (
    AirbyteErrorTraceMessage,
    AirbyteLogMessage,
    AirbyteMessage,
    AirbyteMessageSerializer,
    AirbyteTraceMessage,
    FailureType,
    Level,
    TraceType,
)
from airbyte_cdk.models import Type as MessageType
from airbyte_cdk.sources.streams.concurrent.exceptions import ExceptionWithDisplayMessage
from airbyte_cdk.utils.traced_exception import AirbyteTracedException


def test_failed_streams_summary_uses_public_message_for_traced_errors():
    error = AirbyteTracedException(
        message="Customers unavailable", internal_message="Response body: private"
    )
    message = generate_failed_streams_error_message(
        {"customers": [error], "orders": [ValueError("invalid order")]}
    )
    assert message == (
        "During the sync, the following streams did not sync successfully: "
        "customers: Customers unavailable\norders: ValueError('invalid order')"
    )


@pytest.mark.parametrize(
    "error",
    [
        AirbyteTracedException(internal_message="secret internal", message=None),
        AirbyteTracedException.from_exception(RuntimeError("secret internal")),
    ],
)
def test_failed_streams_summary_omits_internal_message_when_public_message_is_missing(
    error: AirbyteTracedException,
) -> None:
    assert generate_failed_streams_error_message({"customers": [error]}) == (
        "During the sync, the following streams did not sync successfully: "
        "customers: Something went wrong in the connector. See the logs for more details."
    )


def test_given_exception_is_traced_exception_when_assemble_uncaught_exception_then_return_same_exception():
    exception = AirbyteTracedException()
    assembled_exception = assemble_uncaught_exception(type(exception), exception)
    assert exception == assembled_exception


def test_given_exception_not_traced_exception_when_assemble_uncaught_exception_then_return_traced_exception():
    exception = ValueError("any error")
    assembled_exception = assemble_uncaught_exception(type(exception), exception)
    assert isinstance(assembled_exception, AirbyteTracedException)


def test_given_exception_with_display_message_when_assemble_uncaught_exception_then_internal_message_contains_display_message():
    display_message = "some display message"
    exception = ExceptionWithDisplayMessage(display_message)
    assembled_exception = assemble_uncaught_exception(type(exception), exception)
    assert display_message in assembled_exception.internal_message


def test_uncaught_exception_handler():
    cmd = "from airbyte_cdk.logger import init_logger; from airbyte_cdk.exception_handler import init_uncaught_exception_handler; logger = init_logger('airbyte'); init_uncaught_exception_handler(logger); raise 1"
    exception_message = "exceptions must derive from BaseException"

    traceback_start = "Traceback (most recent call last):"
    file_reference = 'File "<string>", line 1, in <module>'

    with pytest.raises(subprocess.CalledProcessError) as err:
        subprocess.check_output([sys.executable, "-c", cmd], stderr=subprocess.STDOUT)

    assert not err.value.stderr, "nothing on the stderr"

    stdout_lines = err.value.output.decode("utf-8").strip().split("\n")
    assert len(stdout_lines) == 2

    log_output, trace_output = stdout_lines

    out_log_message = AirbyteMessageSerializer.load(json.loads(log_output))
    assert traceback_start in out_log_message.log.message, (
        "Log message should contain traceback start"
    )
    assert file_reference in out_log_message.log.message, (
        "Log message should contain file reference"
    )
    assert exception_message in out_log_message.log.message, (
        "Log message should contain expected exception message"
    )

    out_trace_message = AirbyteMessageSerializer.load(json.loads(trace_output))
    assert out_trace_message.trace.emitted_at > 0
    assert traceback_start in out_trace_message.trace.error.stack_trace, (
        "Trace message should contain traceback start"
    )
    assert file_reference in out_trace_message.trace.error.stack_trace, (
        "Trace message should contain file reference"
    )
    assert out_trace_message.trace.error.internal_message == exception_message, (
        "Trace message should contain expected exception message"
    )
