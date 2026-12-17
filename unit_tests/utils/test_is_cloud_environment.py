#
# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
#

import os
from unittest import mock

import pytest

from airbyte_cdk.utils import is_airbyte_cloud, is_cloud_environment


@pytest.mark.parametrize(
    "env, expected",
    [
        pytest.param({"AIRBYTE_EDITION": "cloud"}, True, id="edition_lowercase"),
        pytest.param({"AIRBYTE_EDITION": "CLOUD"}, True, id="edition_uppercase"),
        pytest.param({"AIRBYTE_EDITION": "community"}, False, id="edition_community"),
        pytest.param(
            {"AIRBYTE_EDITION": "CLOUD", "DEPLOYMENT_MODE": "CLOUD"}, True, id="both_cloud"
        ),
        pytest.param(
            {"AIRBYTE_EDITION": "COMMUNITY", "DEPLOYMENT_MODE": "OSS"}, False, id="both_oss"
        ),
    ],
)
def test_is_cloud_environment(env: dict[str, str], expected: bool) -> None:
    with mock.patch.dict(os.environ, env, clear=True):
        assert is_cloud_environment() is expected


def test_is_cloud_environment_ignores_legacy_only() -> None:
    with mock.patch.dict(os.environ, {"DEPLOYMENT_MODE": "CLOUD"}, clear=True):
        assert is_cloud_environment() is False


@pytest.mark.parametrize(
    "env, expected",
    [
        pytest.param({}, False, id="unset"),
        pytest.param({"AIRBYTE_EDITION": ""}, False, id="empty"),
        pytest.param({"AIRBYTE_EDITION": " \t"}, False, id="whitespace"),
        pytest.param({"AIRBYTE_EDITION": "OSS"}, False, id="oss"),
        pytest.param({"AIRBYTE_EDITION": "UNKNOWN"}, False, id="unknown"),
        pytest.param({"DEPLOYMENT_MODE": "CLOUD"}, False, id="legacy_only"),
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
        assert is_cloud_environment() is expected
