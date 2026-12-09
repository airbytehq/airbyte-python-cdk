"""Best-effort operational metrics emitted by the Manifest Server parent process."""

import importlib
import logging
import os
import signal
from functools import cache
from typing import Any

from .security_events import WorkerOperation

logger = logging.getLogger("airbyte.manifest-server")

WORKER_ABNORMAL_EXIT = "airbyte.manifest_server.worker_abnormal_exit"
OPERATION_TIMEOUT = "airbyte.manifest_server.operation_timeout"
ADMISSION_REJECTED = "airbyte.manifest_server.admission_rejected"

_KNOWN_SIGNAL_NAMES = frozenset({"sigkill", "sigterm", "sigsegv", "sigabrt"})


def _constant_tags() -> list[str]:
    tags = []
    if environment := os.getenv("DD_ENV") or os.getenv("DEPLOYMENT_ENV"):
        tags.append(f"env:{environment}")
    if service := os.getenv("DD_SERVICE"):
        tags.append(f"service:{service}")
    return tags


@cache
def _get_client() -> Any | None:
    host = os.getenv("DD_AGENT_HOST")
    if not host:
        return None

    port = int(os.getenv("DD_DOGSTATSD_PORT", "8125"))
    # Monitors filter on these deployment tags, so do not rely on origin enrichment.
    dogstatsd = importlib.import_module("datadog")
    return dogstatsd.DogStatsd(
        host=host,
        port=port,
        constant_tags=_constant_tags(),
        disable_telemetry=True,
    )


def _increment(metric: str, tags: dict[str, str]) -> None:
    try:
        client = _get_client()
        if client is not None:
            client.increment(metric, tags=[f"{key}:{value}" for key, value in tags.items()])
    except Exception:
        logger.warning("Could not emit Manifest Server metric %s", metric, exc_info=True)


def record_worker_abnormal_exit(operation: WorkerOperation, exit_code: int) -> None:
    if exit_code < 0:
        termination = "signal"
        try:
            signal_name = signal.Signals(-exit_code).name.lower()
        except ValueError:
            signal_name = "other"
        signal_tag = signal_name if signal_name in _KNOWN_SIGNAL_NAMES else "other"
    else:
        termination = "exit"
        signal_tag = "none"

    _increment(
        WORKER_ABNORMAL_EXIT,
        {
            "operation": operation,
            "termination": termination,
            "signal": signal_tag,
        },
    )


def record_operation_timeout(operation: WorkerOperation) -> None:
    _increment(OPERATION_TIMEOUT, {"operation": operation})


def record_admission_rejected(operation: WorkerOperation) -> None:
    _increment(ADMISSION_REJECTED, {"operation": operation, "reason": "busy"})
