#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import os
from unittest import mock

import pytest

from airbyte_cdk.models import FailureType
from airbyte_cdk.utils import AirbyteTracedException, is_airbyte_cloud, is_cloud_environment


@pytest.mark.parametrize(
    "env, expected",
    [
        pytest.param({}, False, id="neither_set"),
        pytest.param({"AIRBYTE_EDITION": "cloud"}, True, id="edition_lowercase"),
        pytest.param({"AIRBYTE_EDITION": "CLOUD"}, True, id="edition_uppercase"),
        pytest.param({"AIRBYTE_EDITION": "community"}, False, id="edition_community"),
        pytest.param({"DEPLOYMENT_MODE": "CLOUD"}, True, id="deployment_mode_uppercase"),
        pytest.param({"DEPLOYMENT_MODE": "cloud"}, True, id="deployment_mode_lowercase"),
        pytest.param({"DEPLOYMENT_MODE": "OSS"}, False, id="deployment_mode_oss"),
        pytest.param(
            {"AIRBYTE_EDITION": "CLOUD", "DEPLOYMENT_MODE": "CLOUD"}, True, id="both_cloud"
        ),
        pytest.param(
            {"AIRBYTE_EDITION": "COMMUNITY", "DEPLOYMENT_MODE": "OSS"}, False, id="both_oss"
        ),
    ],
)
def test_is_cloud_environment(env, expected):
    with mock.patch.dict(os.environ, env, clear=True):
        assert is_cloud_environment() is expected


@pytest.mark.parametrize(
    "env, expected",
    [
        pytest.param({"AIRBYTE_EDITION": "CLOUD"}, True, id="cloud"),
        pytest.param({"AIRBYTE_EDITION": " \tcLoUd\n"}, True, id="normalized_cloud"),
        pytest.param({"AIRBYTE_EDITION": "COMMUNITY"}, False, id="community"),
        pytest.param({"AIRBYTE_EDITION": " \tcOmMuNiTy\n"}, False, id="normalized_community"),
        pytest.param(
            {"AIRBYTE_EDITION": "COMMUNITY", "DEPLOYMENT_MODE": "CLOUD"},
            False,
            id="community_ignores_legacy_cloud",
        ),
        pytest.param(
            {"AIRBYTE_EDITION": "CLOUD", "DEPLOYMENT_MODE": "OSS"},
            True,
            id="cloud_ignores_legacy_oss",
        ),
    ],
)
def test_is_airbyte_cloud(env: dict[str, str], expected: bool) -> None:
    with mock.patch.dict(os.environ, env, clear=True):
        assert is_airbyte_cloud() is expected


@pytest.mark.parametrize(
    "env",
    [
        pytest.param({}, id="unset"),
        pytest.param({"AIRBYTE_EDITION": ""}, id="empty"),
        pytest.param({"AIRBYTE_EDITION": " \t"}, id="whitespace"),
        pytest.param({"AIRBYTE_EDITION": "OSS"}, id="oss"),
        pytest.param({"AIRBYTE_EDITION": "UNKNOWN"}, id="unknown"),
        pytest.param({"DEPLOYMENT_MODE": "CLOUD"}, id="legacy_only"),
    ],
)
def test_is_airbyte_cloud_rejects_invalid_edition(env: dict[str, str]) -> None:
    with mock.patch.dict(os.environ, env, clear=True):
        with pytest.raises(
            AirbyteTracedException, match="AIRBYTE_EDITION must be set to CLOUD or COMMUNITY"
        ) as exc:
            is_airbyte_cloud()

    assert exc.value.failure_type is FailureType.system_error
