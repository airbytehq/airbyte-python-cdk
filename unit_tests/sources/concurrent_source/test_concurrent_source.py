# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

import logging
from concurrent.futures import ThreadPoolExecutor
from queue import Queue
from threading import Event, Thread, current_thread
from typing import Iterable
from unittest.mock import Mock

import pytest

from airbyte_cdk.models import AirbyteLogMessage, AirbyteMessage, Level, Type
from airbyte_cdk.sources.concurrent_source.concurrent_source import ConcurrentSource
from airbyte_cdk.sources.concurrent_source.thread_pool_manager import ThreadPoolManager
from airbyte_cdk.sources.message import InMemoryMessageRepository
from airbyte_cdk.sources.message.concurrent_repository import ConcurrentMessageRepository
from airbyte_cdk.sources.streams.concurrent.cursor import FinalStateCursor
from airbyte_cdk.sources.streams.concurrent.default_stream import DefaultStream
from airbyte_cdk.sources.streams.concurrent.partitions.partition import Partition
from airbyte_cdk.sources.streams.concurrent.partitions.partition_generator import PartitionGenerator
from airbyte_cdk.sources.streams.concurrent.partitions.types import QueueItem
from airbyte_cdk.sources.types import Record


class _ObservedQueue(Queue[QueueItem]):
    def __init__(self, blocked_item_type: type[QueueItem]) -> None:
        super().__init__(maxsize=1)
        self.blocked_item_type = blocked_item_type
        self.producer_blocked = Event()
        self.producers: set[Thread] = set()

    def put(self, item: QueueItem, block: bool = True, timeout: float | None = None) -> None:
        if block:
            self.producers.add(current_thread())
            if isinstance(item, self.blocked_item_type) and self.full():
                self.producer_blocked.set()
        # Bound legacy blocking puts so a failing test can still shut down the executor.
        super().put(item, block, timeout if timeout is not None else 2)


def _records() -> Iterable[Record]:
    for index in range(100):
        yield Record(data={"id": index}, stream_name="fake")


@pytest.mark.parametrize(
    ("exit_mode", "blocked_item_type"),
    [("close", Partition), ("raise", Record), ("throw", Record)],
)
def test_read_stops_workers_when_consumer_exits_early(
    exit_mode: str, blocked_item_type: type[QueueItem]
) -> None:
    queue = _ObservedQueue(blocked_item_type)
    logger = logging.getLogger(__name__)
    repository = InMemoryMessageRepository()
    partition = Mock(spec=Partition)
    partition.stream_name.return_value = "fake"
    partition.read.side_effect = _records
    generator = Mock(spec=PartitionGenerator)
    generator.generate.return_value = iter([partition] * 10)
    stream = DefaultStream(
        generator, "fake", {}, ["id"], None, logger, FinalStateCursor("fake", None, repository)
    )
    error = RuntimeError("simulated consumer failure")

    executor = ThreadPoolExecutor(max_workers=2)
    try:
        source = ConcurrentSource(ThreadPoolManager(executor, logger), logger, queue=queue)

        if exit_mode == "raise":

            def consume() -> None:
                for index, _ in enumerate(source.read([stream])):
                    if index == 4:
                        assert queue.producer_blocked.wait(1)
                        raise error

            with pytest.raises(RuntimeError) as raised:
                consume()
            assert raised.value is error
        else:
            messages = source.read([stream])
            try:
                if exit_mode == "throw":
                    for _ in range(4):
                        next(messages)
                else:
                    next(messages)
                assert queue.producer_blocked.wait(1)
                if exit_mode == "throw":
                    with pytest.raises(RuntimeError) as raised:
                        messages.throw(error)
                    assert raised.value is error
                else:
                    messages.close()
            finally:
                messages.close()

        for worker in queue.producers.copy():
            worker.join(timeout=1)
            assert not worker.is_alive(), "worker did not exit after the consumer stopped"
    finally:
        executor.shutdown(cancel_futures=True)


def test_read_stops_worker_publishing_messages_to_full_queue() -> None:
    queue = _ObservedQueue(AirbyteMessage)
    stop_event = Event()
    repository = ConcurrentMessageRepository(
        queue, InMemoryMessageRepository(), stop_event=stop_event
    )
    logger = logging.getLogger(__name__)
    message = AirbyteMessage(type=Type.LOG, log=AirbyteLogMessage(level=Level.INFO, message="log"))

    def read_partition() -> Iterable[Record]:
        for record in _records():
            repository.emit_message(message)
            yield record

    partition = Mock(spec=Partition)
    partition.stream_name.return_value = "fake"
    partition.read.side_effect = read_partition
    generator = Mock(spec=PartitionGenerator)
    generator.generate.return_value = iter([partition])
    stream = DefaultStream(
        generator, "fake", {}, ["id"], None, logger, FinalStateCursor("fake", None, repository)
    )

    executor = ThreadPoolExecutor(max_workers=2)
    try:
        source = ConcurrentSource(
            ThreadPoolManager(executor, logger),
            logger,
            queue=queue,
            message_repository=repository,
            stop_event=stop_event,
        )
        messages = source.read([stream])
        try:
            next(messages)
            while next(messages) != message:
                pass
            assert queue.producer_blocked.wait(1)
        finally:
            messages.close()

        for worker in queue.producers.copy():
            worker.join(timeout=1)
            assert not worker.is_alive(), "worker did not exit after the consumer stopped"
    finally:
        executor.shutdown(cancel_futures=True)
