# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

import logging
from datetime import datetime
from typing import Any, Callable, Mapping, Optional

from airbyte_cdk.sources.declarative.migrations.state_migration import StateMigration

_GLOBAL_STATE_KEY = "state"
_PER_PARTITION_STATE_KEY = "states"
_USE_GLOBAL_CURSOR_KEY = "use_global_cursor"
_CARRIED_OVER_KEYS = ("lookback_window", "parent_state")

logger = logging.getLogger("airbyte")


class PerPartitionToGlobalStateMigration(StateMigration):
    """
    Moves a stream that saved one cursor per partition onto its global cursor and drops the per-partition entries.

    Use it when a stream's manifest asks for a global cursor (a GroupingPartitionRouter, or
    `global_substream_cursor: true`) but connections still hold per-partition state. Saved
    `use_global_cursor: false` takes precedence over the manifest, so without this migration those connections keep
    collecting per-partition entries.

    The new global cursor is the oldest of the saved global `state` and every partition's cursor, so every partition
    read in the migrated sync starts at or before where it stopped. A partition's cursor can be behind the global one
    because it was not read in the last completed sync (for example its parent did not change) or because it had no
    newer records; both are kept safe by starting from the oldest. The cost is a one-time re-read from that point. A
    partition that never returned a record keeps the stream's start value as its cursor, and a leftover entry for a
    parent that no longer exists keeps its last, possibly very old, cursor; one such entry pulls that re-read back for
    every partition. Re-read records arrive as duplicates unless the destination deduplicates by primary key.

    With `incremental_dependency`, a saved `parent_state` is kept, so partitions whose parent has not changed are not
    read in the migrated sync. When their parent changes later they start from the global cursor, as on any global
    cursor, instead of from their own saved cursor. Without a saved `parent_state`, the parent is seeded from the
    migrated global cursor and re-read from that point.

    State is left unchanged when it has no global `state`, or when a partition has no cursor value or a value that
    cannot be parsed, because the migration could not tell how far each partition was read.

    Example input state:
    {
      "use_global_cursor": false,
      "states": [{"partition": {"id": "1"}, "cursor": {"updated_at": "2024-01-01"}}],
      "state": {"updated_at": "2024-01-03"},
      "lookback_window": 3600,
      "parent_state": {}
    }
    Example output state:
    {
      "use_global_cursor": true,
      "state": {"updated_at": "2024-01-01"},
      "lookback_window": 3600,
      "parent_state": {}
    }
    """

    def __init__(
        self,
        cursor_field: str,
        parse_cursor_value: Callable[[str], datetime],
        stream_name: str = "",
    ) -> None:
        self._cursor_field = cursor_field
        self._parse_cursor_value = parse_cursor_value
        self._stream_name = stream_name

    def should_migrate(self, stream_state: Mapping[str, Any]) -> bool:
        if (
            stream_state.get(_USE_GLOBAL_CURSOR_KEY, False)
            or _PER_PARTITION_STATE_KEY not in stream_state
        ):
            return False
        if self._oldest_cursor_value(stream_state) is None:
            reason = (
                "it has no global `state` yet"
                if self._cursor_field not in (stream_state.get(_GLOBAL_STATE_KEY) or {})
                else "a cursor value is missing or cannot be parsed"
            )
            logger.info(
                f"Per-partition state of stream `{self._stream_name}` was not moved to the global cursor because "
                f"{reason}."
            )
            return False
        return True

    def migrate(self, stream_state: Mapping[str, Any]) -> Mapping[str, Any]:
        migrated: dict[str, Any] = {
            _USE_GLOBAL_CURSOR_KEY: True,
            _GLOBAL_STATE_KEY: {self._cursor_field: self._oldest_cursor_value(stream_state)},
        }
        for key in _CARRIED_OVER_KEYS:
            if key in stream_state:
                migrated[key] = stream_state[key]
        return migrated

    def _oldest_cursor_value(self, stream_state: Mapping[str, Any]) -> Optional[Any]:
        """
        Returns the saved cursor value (as written) that parses to the oldest datetime across the global state and
        every partition, or None if the global state or any partition has no cursor value, or any value cannot be parsed.
        """
        global_state = stream_state.get(_GLOBAL_STATE_KEY) or {}
        if self._cursor_field not in global_state:
            return None
        values = [global_state[self._cursor_field]]
        for entry in stream_state.get(_PER_PARTITION_STATE_KEY) or []:
            partition_cursor = entry.get("cursor") or {}
            if self._cursor_field not in partition_cursor:
                return None
            values.append(partition_cursor[self._cursor_field])
        try:
            return min(values, key=lambda value: self._parse_cursor_value(str(value)))
        except (ValueError, OverflowError, OSError):
            return None
