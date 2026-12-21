#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import logging
from collections.abc import Generator, Iterable
from concurrent.futures import ThreadPoolExecutor
from queue import Queue
from threading import Event, Thread, current_thread
from unittest.mock import Mock

import pytest

from airbyte_cdk.models import AirbyteMessage, Level, Type
from airbyte_cdk.sources.concurrent_source.concurrent_source import ConcurrentSource
from airbyte_cdk.sources.concurrent_source.thread_pool_manager import ThreadPoolManager
from airbyte_cdk.sources.message import InMemoryMessageRepository
from airbyte_cdk.sources.message.concurrent_repository import ConcurrentMessageRepository
from airbyte_cdk.sources.streams.concurrent.cursor import Cursor
from airbyte_cdk.sources.streams.concurrent.default_stream import DefaultStream
from airbyte_cdk.sources.streams.concurrent.partitions.partition import Partition
from airbyte_cdk.sources.streams.concurrent.partitions.partition_generator import PartitionGenerator
from airbyte_cdk.sources.streams.concurrent.partitions.types import QueueItem
from airbyte_cdk.sources.types import Record


class _SmallQueue(Queue[QueueItem]):
    def __init__(self) -> None:
        super().__init__(maxsize=2)
        self.producer_blocked = Event()
        self.producer: Thread | None = None

    def put(self, item: QueueItem, block: bool = True, timeout: float | None = None) -> None:
        if self.full() and (
            isinstance(item, Partition)
            or (isinstance(item, Record) and item.data["id"] > 2)
            or (isinstance(item, AirbyteMessage) and item.type == Type.LOG)
        ):
            self.producer = current_thread()
            self.producer_blocked.set()
        super().put(item, block, timeout)

    def release_blocked_producer(self) -> None:
        with self.not_full:
            self.maxsize = 100
            self.not_full.notify_all()


@pytest.mark.parametrize(
    "blocked_worker", ["partition-reader", "partition-enqueuer", "message-repository"]
)
def test_early_read_exit_stops_worker_with_full_queue(blocked_worker: str) -> None:
    queue = _SmallQueue()
    logger = logging.getLogger(__name__)
    executor = ThreadPoolExecutor(max_workers=1)
    thread_pool = ThreadPoolManager(executor, logger)
    memory_repository = InMemoryMessageRepository()
    repository = (
        ConcurrentMessageRepository(queue, memory_repository)
        if blocked_worker == "message-repository"
        else memory_repository
    )
    cursor = Mock(spec=Cursor)
    partition = Mock(spec=Partition)
    partition.stream_name.return_value = "stream"
    partition.read.return_value = (Record(data={"id": i}, stream_name="stream") for i in range(10))
    generator = Mock(spec=PartitionGenerator)
    generator.generate.return_value = iter(
        [partition] if blocked_worker == "partition-reader" else [partition] * 10
    )
    if blocked_worker == "message-repository":

        def generate_with_logs() -> Iterable[Partition]:
            for _ in range(10):
                repository.log_message(Level.INFO, lambda: {"message": "Generating partition"})
            yield partition

        generator.generate.side_effect = generate_with_logs
    stream = DefaultStream(generator, "stream", {}, [], None, logger, cursor)
    source = ConcurrentSource(
        threadpool=thread_pool, logger=logger, queue=queue, message_repository=repository
    )
    messages = source.read([stream])
    assert isinstance(messages, Generator)

    try:
        if blocked_worker == "partition-reader":
            assert next(message for message in messages if message.type == Type.RECORD)
        else:
            assert next(messages).type == Type.TRACE
        assert queue.producer_blocked.wait(timeout=2)
        assert queue.full()
        assert queue.producer is not None
        thread_pool.submit(Mock())
        pending = thread_pool._futures[-1]

        if blocked_worker == "partition-reader":
            messages.close()
        else:
            with pytest.raises(RuntimeError, match="consumer failed"):
                messages.throw(RuntimeError("consumer failed"))

        queue.producer.join(timeout=2)
        assert not queue.producer.is_alive(), "worker is still blocked on the full queue"
        assert pending.cancelled(), "pending work was not cancelled"
        cursor.close_partition.assert_not_called()
    finally:
        messages.close()
        queue.release_blocked_producer()
        executor.shutdown(wait=True, cancel_futures=True)
