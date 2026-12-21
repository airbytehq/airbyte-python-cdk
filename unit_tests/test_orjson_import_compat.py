#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#
import meteorjson


def test_import_orjson_resolves_to_meteorjson():
    # Connector code imports `orjson` without declaring it, in two forms. The `orjson` extra of `meteorjson` keeps both working.
    import orjson
    from orjson import orjson as orjson_extension

    assert orjson is meteorjson
    assert orjson_extension.dumps is meteorjson.dumps
