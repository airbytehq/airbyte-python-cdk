#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#
import meteorjson


def test_import_orjson_resolves_to_meteorjson():
    # Connector code imports `orjson` without declaring it. The `orjson` extra of `meteorjson` keeps that import working.
    import orjson

    assert orjson is meteorjson
