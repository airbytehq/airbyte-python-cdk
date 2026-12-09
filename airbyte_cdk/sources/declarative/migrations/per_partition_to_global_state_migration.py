# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

import logging
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Optional, Tuple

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
    cursor, instead of from their own saved cursor. Without a saved `parent_state`, a parent that uses the same cursor
    field name is seeded from the migrated global cursor and re-read from that point; any other parent is re-read
    from its own start.

    The new global cursor is written in UTC in the stream's `datetime_format`, so a parent stream seeded from it reads it
    with its own formats.

    When the stream also lists LegacyToPerPartitionStateMigration, legacy state has no global `state` yet, so this
    migration runs on the sync after the legacy one. On a StateDelegatingStream, `api_retention_period` is checked
    against the state as saved, before this migration runs.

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
        parse_cursor_value: Callable[[Any], datetime],
        format_cursor_value: Callable[[datetime], Any],
        stream_name: str = "",
    ) -> None:
        self._cursor_field = cursor_field
        self._parse_cursor_value = parse_cursor_value
        self._format_cursor_value = format_cursor_value
        self._stream_name = stream_name

    def should_migrate(self, stream_state: Mapping[str, Any]) -> bool:
        if (
            stream_state.get(_USE_GLOBAL_CURSOR_KEY, False)
            or _PER_PARTITION_STATE_KEY not in stream_state
        ):
            return False
        oldest_value, reason = self._oldest_cursor_value(stream_state)
        if oldest_value is None:
            logger.info(
                f"Per-partition state of stream `{self._stream_name}` was not moved to the global cursor because "
                f"{reason}."
            )
            return False
        return True

    def migrate(self, stream_state: Mapping[str, Any]) -> Mapping[str, Any]:
        migrated: dict[str, Any] = {
            _USE_GLOBAL_CURSOR_KEY: True,
            _GLOBAL_STATE_KEY: {
                self._cursor_field: self._format_cursor_value(
                    # In UTC, so a format with a literal "Z" does not keep a saved offset's local clock time
                    self._parse_cursor_value(self._oldest_cursor_value(stream_state)[0]).astimezone(
                        timezone.utc
                    )
                )
            },
        }
        for key in _CARRIED_OVER_KEYS:
            if key in stream_state:
                migrated[key] = stream_state[key]
        return migrated

    def _oldest_cursor_value(self, stream_state: Mapping[str, Any]) -> Tuple[Optional[Any], str]:
        """
        Returns the saved cursor value (as saved) that parses to the oldest datetime across the global state and
        every partition, or None and the reason the values cannot be compared safely.
        """
        global_state = stream_state.get(_GLOBAL_STATE_KEY)
        if not global_state:
            return None, "it has no global `state` yet"
        if not isinstance(global_state, Mapping) or self._cursor_field not in global_state:
            return None, f"its global `state` has no `{self._cursor_field}` value"
        values = [global_state[self._cursor_field]]
        partitions = stream_state.get(_PER_PARTITION_STATE_KEY) or []
        if not isinstance(partitions, list):
            return None, "its per-partition `states` is not a list"
        for entry in partitions:
            partition_cursor = (entry.get("cursor") if isinstance(entry, Mapping) else None) or {}
            if (
                not isinstance(partition_cursor, Mapping)
                or self._cursor_field not in partition_cursor
            ):
                return None, f"a partition has no `{self._cursor_field}` value"
            values.append(partition_cursor[self._cursor_field])
        try:
            # Values are parsed as saved, like the runtime cursor does: an epoch saved as a number stays a number.
            return min(values, key=self._parse_cursor_value), ""
        except (ValueError, TypeError, OverflowError, OSError):
            return (
                None,
                f"a saved `{self._cursor_field}` value cannot be parsed with the stream's datetime formats",
            )
