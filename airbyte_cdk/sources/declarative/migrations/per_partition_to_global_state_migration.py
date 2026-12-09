# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

from typing import Any, Mapping

from airbyte_cdk.sources.declarative.migrations.state_migration import StateMigration

_GLOBAL_STATE_KEY = "state"
_PER_PARTITION_STATE_KEY = "states"
_USE_GLOBAL_CURSOR_KEY = "use_global_cursor"
_CARRIED_OVER_KEYS = ("lookback_window", "parent_state")


class PerPartitionToGlobalStateMigration(StateMigration):
    """
    Moves a stream that saved one cursor per partition onto its global cursor and drops the per-partition entries.

    Use it when a stream stops needing per-partition state, for example after its partitions are batched with a
    GroupingPartitionRouter. Saved state keeps `use_global_cursor: false`, which takes precedence over the cursor
    the manifest asks for, so without this migration existing connections keep collecting per-partition entries.

    The global `state` written by ConcurrentPerPartitionCursor only advances once a sync completes, so every
    partition has been read up to it. That is the same value the cursor falls back to when it switches to a
    global cursor after too many partitions. State without a global `state` is left unchanged, because the
    migration cannot tell how far each partition was read.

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
      "state": {"updated_at": "2024-01-03"},
      "lookback_window": 3600,
      "parent_state": {}
    }
    """

    def should_migrate(self, stream_state: Mapping[str, Any]) -> bool:
        return (
            bool(stream_state.get(_GLOBAL_STATE_KEY))
            and not stream_state.get(_USE_GLOBAL_CURSOR_KEY, False)
            and _PER_PARTITION_STATE_KEY in stream_state
        )

    def migrate(self, stream_state: Mapping[str, Any]) -> Mapping[str, Any]:
        migrated: dict[str, Any] = {
            _USE_GLOBAL_CURSOR_KEY: True,
            _GLOBAL_STATE_KEY: stream_state[_GLOBAL_STATE_KEY],
        }
        for key in _CARRIED_OVER_KEYS:
            if key in stream_state:
                migrated[key] = stream_state[key]
        return migrated
