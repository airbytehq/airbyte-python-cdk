#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#

import os

CLOUD_DEPLOYMENT_MODE = "cloud"


def is_airbyte_cloud() -> bool:
    """Return whether `AIRBYTE_EDITION` selects Cloud. Missing or other values use OSS behavior."""
    return os.environ.get("AIRBYTE_EDITION", "").strip().casefold() == CLOUD_DEPLOYMENT_MODE


def is_cloud_environment() -> bool:
    """Compatibility name for the Airbyte edition check."""
    return is_airbyte_cloud()
