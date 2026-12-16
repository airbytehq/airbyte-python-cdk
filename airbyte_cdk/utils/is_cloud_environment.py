#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#

import os

from .traced_exception import AirbyteTracedException

CLOUD_DEPLOYMENT_MODE = "cloud"


def is_airbyte_cloud() -> bool:
    """Return whether the required `AIRBYTE_EDITION` selects Cloud rather than Community."""
    edition = os.environ.get("AIRBYTE_EDITION", "").strip().casefold()
    if edition == CLOUD_DEPLOYMENT_MODE:
        return True
    if edition == "community":
        return False
    raise AirbyteTracedException(
        internal_message="Invalid or missing AIRBYTE_EDITION.",
        message="AIRBYTE_EDITION must be set to CLOUD or COMMUNITY by the platform. "
        "If you run the connector image manually, pass the appropriate value with Docker's -e option.",
    )


def is_cloud_environment() -> bool:
    """Compatibility name for the required Airbyte edition check."""
    return is_airbyte_cloud()
