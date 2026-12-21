#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

from queue import Full, Queue
from threading import Event

from airbyte_cdk.sources.streams.concurrent.partitions.types import QueueItem


def put_until_stopped(queue: Queue[QueueItem], item: QueueItem, stop_event: Event | None) -> bool:
    if stop_event is None:
        queue.put(item)
        return True

    while not stop_event.is_set():
        try:
            queue.put(item, timeout=0.1)
            return True
        except Full:
            continue
    return False
