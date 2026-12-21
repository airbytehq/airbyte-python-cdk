# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

from queue import Full, Queue
from threading import Event

from airbyte_cdk.sources.streams.concurrent.partitions.types import QueueItem


def put_until_stopped(queue: Queue[QueueItem], item: QueueItem, stop_event: Event) -> bool:
    while not stop_event.is_set():
        try:
            queue.put(item, timeout=0.1)
        except Full:
            continue
        return True
    return False
