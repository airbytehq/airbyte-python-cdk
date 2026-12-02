#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#

import base64
import json
import logging
from copy import deepcopy
from datetime import timedelta, timezone
from unittest.mock import Mock, patch

import freezegun
import pytest
import requests
from requests import Response
from requests_mock import Mocker

from airbyte_cdk.models import FailureType, Level
from airbyte_cdk.sources.declarative.auth import DeclarativeOauth2Authenticator
from airbyte_cdk.sources.declarative.auth.jwt import JwtAuthenticator
from airbyte_cdk.sources.message import InMemoryMessageRepository
from airbyte_cdk.sources.streams.http.requests_native_auth.oauth import (
    SingleUseRefreshTokenOauth2Authenticator,
)
from airbyte_cdk.test.mock_http import HttpMocker, HttpRequest, HttpResponse
from airbyte_cdk.utils import AirbyteTracedException, airbyte_secrets_utils
from airbyte_cdk.utils.airbyte_secrets_utils import filter_secrets, update_secrets
from airbyte_cdk.utils.datetime_helpers import AirbyteDateTime, ab_datetime_now, ab_datetime_parse

LOGGER = logging.getLogger(__name__)

resp = Response()

config = {
    "refresh_endpoint": "https://refresh_endpoint.com",
    "client_id": "some_client_id",
    "client_secret": "some_client_secret",
    "token_expiry_date": (ab_datetime_now() - timedelta(days=2)).isoformat(),
    "custom_field": "in_outbound_request",
    "another_field": "exists_in_body",
    "grant_type": "some_grant_type",
    "access_token": "some_access_token",
}
parameters = {"refresh_token": "some_refresh_token"}


@pytest.mark.parametrize("rotate", [False, True])
def test_oauth_diagnostics_mask_credentials(
    rotate: bool, requests_mock: Mocker, monkeypatch: pytest.MonkeyPatch
) -> None:
    endpoint = "https://oauth.example.com/token"
    client_secret = "fake-client-credential"
    old_refresh_token = "fake-prior-credential"
    access_token = "fake-access-credential"
    new_refresh_token = "fake-renewed-credential"
    monkeypatch.setattr(
        airbyte_secrets_utils, "__SECRETS_FROM_CONFIG", [client_secret, old_refresh_token]
    )
    repository = InMemoryMessageRepository(Level.DEBUG)
    token_config = {"credentials": {"refresh_token": old_refresh_token}}
    requests_mock.post(
        endpoint,
        json={
            "access_token": access_token,
            "expires_in": 1000,
            "tokens": {"custom_refresh_key": new_refresh_token},
        },
    )

    if rotate:
        authenticator = SingleUseRefreshTokenOauth2Authenticator(
            token_config,
            token_refresh_endpoint=endpoint,
            client_id="example-client",
            client_secret=client_secret,
            refresh_token_name="custom_refresh_key",
            message_repository=repository,
            emit_control_message_to_message_repository=True,
        )
        authenticator.refresh_and_set_access_token()
        assert token_config["credentials"]["refresh_token"] == new_refresh_token
    else:
        declarative_authenticator = DeclarativeOauth2Authenticator(
            token_refresh_endpoint=endpoint,
            client_id="example-client",
            client_secret=client_secret,
            refresh_token=old_refresh_token,
            refresh_token_name="custom_refresh_key",
            message_repository=repository,
            config=token_config,
            parameters={},
        )
        refreshed_access_token, _ = declarative_authenticator.refresh_access_token()
        assert refreshed_access_token == access_token

    (message,) = [entry.log.message for entry in repository.consume_queue() if entry.log]
    assert json.loads(message)["http"]["type"] == "AUTH"
    assert not any(
        credential in message
        for credential in (client_secret, old_refresh_token, access_token, new_refresh_token)
    )


class TestOauth2Authenticator:
    """
    Test class for OAuth2Authenticator.
    """

    def test_refresh_request_body(self):
        """
        Request body should match given configuration.
        """
        scopes = ["scope1", "scope2"]
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            scopes=["scope1", "scope2"],
            token_expiry_date="{{ config['token_expiry_date'] }}",
            refresh_request_body={
                "custom_field": "{{ config['custom_field'] }}",
                "another_field": "{{ config['another_field'] }}",
                "scopes": ["no_override"],
            },
            parameters=parameters,
            grant_type="{{ config['grant_type'] }}",
        )
        body = oauth.build_refresh_request_body()
        expected = {
            "grant_type": "some_grant_type",
            "client_id": "some_client_id",
            "client_secret": "some_client_secret",
            "refresh_token": "some_refresh_token",
            "scopes": scopes,
            "custom_field": "in_outbound_request",
            "another_field": "exists_in_body",
        }
        assert body == expected

    def test_refresh_request_headers(self):
        """
        Request headers should match given configuration.
        """
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            token_expiry_date="{{ config['token_expiry_date'] }}",
            refresh_request_headers={
                "Authorization": "Basic {{ [config['client_id'], config['client_secret']] | join(':') | base64encode }}",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            parameters=parameters,
        )
        headers = oauth.build_refresh_request_headers()
        expected = {
            "Authorization": "Basic c29tZV9jbGllbnRfaWQ6c29tZV9jbGllbnRfc2VjcmV0",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        assert headers == expected

        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            token_expiry_date="{{ config['token_expiry_date'] }}",
            parameters=parameters,
        )
        headers = oauth.build_refresh_request_headers()
        assert headers is None

    def test_refresh_request_body_excludes_credentials_when_authorization_header_present(self):
        """
        When refresh_request_headers contains an Authorization header (e.g., Basic auth),
        client_id and client_secret should be excluded from the request body.

        This is required by OAuth providers like Gong that expect credentials ONLY in the
        Authorization header and reject requests that include them in both places.
        """
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            token_expiry_date="{{ config['token_expiry_date'] }}",
            refresh_request_headers={
                "Authorization": "Basic {{ [config['client_id'], config['client_secret']] | join(':') | base64encode }}",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            parameters=parameters,
            grant_type="{{ config['grant_type'] }}",
        )
        body = oauth.build_refresh_request_body()
        expected = {
            "grant_type": "some_grant_type",
            "refresh_token": "some_refresh_token",
        }
        assert body == expected
        assert "client_id" not in body
        assert "client_secret" not in body

    def test_refresh_request_body_includes_credentials_when_no_authorization_header(self):
        """
        When refresh_request_headers does NOT contain an Authorization header,
        client_id and client_secret should be included in the request body (default behavior).
        """
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            token_expiry_date="{{ config['token_expiry_date'] }}",
            refresh_request_headers={
                "Content-Type": "application/x-www-form-urlencoded",
            },
            parameters=parameters,
            grant_type="{{ config['grant_type'] }}",
        )
        body = oauth.build_refresh_request_body()
        expected = {
            "grant_type": "some_grant_type",
            "client_id": "some_client_id",
            "client_secret": "some_client_secret",
            "refresh_token": "some_refresh_token",
        }
        assert body == expected

    def test_send_refresh_request_as_query_params(self):
        """When `send_refresh_request_as_query_params=True` on the declarative
        OAuth authenticator, the standard refresh args are returned by
        `build_refresh_request_query_params()` and `build_refresh_request_body()`
        returns an empty body.

        This matches the shape required by OAuth providers like Gong that
        document their refresh endpoint with refresh args on the URL query
        string instead of the form body.
        """
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            token_expiry_date="{{ config['token_expiry_date'] }}",
            refresh_request_headers={
                "Authorization": "Basic {{ [config['client_id'], config['client_secret']] | join(':') | base64encode }}",
            },
            send_refresh_request_as_query_params=True,
            parameters=parameters,
            grant_type="refresh_token",
        )
        params = oauth.build_refresh_request_query_params()
        assert params == {
            "grant_type": "refresh_token",
            "refresh_token": "some_refresh_token",
        }
        body = oauth.build_refresh_request_body()
        assert body == {}

    def test_send_refresh_request_as_query_params_default_false(self):
        """When `send_refresh_request_as_query_params` is not set, no query
        params are sent on the refresh request.
        """
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            token_expiry_date="{{ config['token_expiry_date'] }}",
            parameters=parameters,
        )
        assert oauth.build_refresh_request_query_params() is None

    def test_refresh_with_encode_config_params(self):
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] | base64encode }}",
            client_secret="{{ config['client_secret'] | base64encode }}",
            config=config,
            parameters={},
            grant_type="client_credentials",
        )
        body = oauth.build_refresh_request_body()
        expected = {
            "grant_type": "client_credentials",
            "client_id": base64.b64encode(config["client_id"].encode("utf-8")).decode(),
            "client_secret": base64.b64encode(config["client_secret"].encode("utf-8")).decode(),
            "refresh_token": None,
        }
        assert body == expected

    def test_client_secret_empty(self):
        config_without_client_secret = deepcopy(config)
        del config_without_client_secret["client_secret"]
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            config=config_without_client_secret,
            parameters={},
            grant_type="client_credentials",
        )
        body = oauth.build_refresh_request_body()
        assert body["client_secret"] == ""

    def test_refresh_with_decode_config_params(self):
        updated_config_fields = {
            "client_id": base64.b64encode(config["client_id"].encode("utf-8")).decode(),
            "client_secret": base64.b64encode(config["client_secret"].encode("utf-8")).decode(),
        }
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] | base64decode }}",
            client_secret="{{ config['client_secret'] | base64decode }}",
            config=config | updated_config_fields,
            parameters={},
            grant_type="client_credentials",
        )
        body = oauth.build_refresh_request_body()
        expected = {
            "grant_type": "client_credentials",
            "client_id": "some_client_id",
            "client_secret": "some_client_secret",
            "refresh_token": None,
        }
        assert body == expected

    def test_refresh_without_refresh_token(self):
        """
        Should work fine for grant_type client_credentials.
        """
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            config=config,
            parameters={},
            grant_type="client_credentials",
        )
        body = oauth.build_refresh_request_body()
        expected = {
            "grant_type": "client_credentials",
            "client_id": "some_client_id",
            "client_secret": "some_client_secret",
            "refresh_token": None,
        }
        assert body == expected

    def test_get_auth_header_without_refresh_token_and_without_refresh_token_endpoint(self):
        """
        Coverred the case when the `access_token_value` is supplied,
        without `token_refresh_endpoint` or `refresh_token` provided.

        In this case, it's expected to have the `access_token_value` provided to return the permanent `auth header`,
        contains the authentication.
        """
        oauth = DeclarativeOauth2Authenticator(
            access_token_value="{{ config['access_token'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            config=config,
            parameters={},
            grant_type="client_credentials",
        )
        assert oauth.get_auth_header() == {"Authorization": "Bearer some_access_token"}

    def test_error_on_refresh_token_grant_without_refresh_token(self):
        """
        Should throw an error if grant_type refresh_token is configured without refresh_token.
        """
        with pytest.raises(ValueError):
            DeclarativeOauth2Authenticator(
                token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
                client_id="{{ config['client_id'] }}",
                client_secret="{{ config['client_secret'] }}",
                config=config,
                parameters={},
                grant_type="refresh_token",
            )

    @freezegun.freeze_time("2022-01-01")
    def test_refresh_access_token(self, mocker):
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ config['refresh_token'] }}",
            config=config,
            scopes=["scope1", "scope2"],
            token_expiry_date="{{ config['token_expiry_date'] }}",
            refresh_request_body={
                "custom_field": "{{ config['custom_field'] }}",
                "another_field": "{{ config['another_field'] }}",
                "scopes": ["no_override"],
            },
            parameters={},
        )

        resp.status_code = 200
        mocker.patch.object(
            resp, "json", return_value={"access_token": "access_token", "expires_in": 1000}
        )
        mocker.patch.object(requests, "request", side_effect=mock_request, autospec=True)
        access_token, token_expiry_date = oauth.refresh_access_token()

        assert access_token == "access_token"
        assert token_expiry_date == ab_datetime_now() + timedelta(seconds=1000)

        filtered = filter_secrets("access_token")
        assert filtered == "****"

    @freezegun.freeze_time("2022-01-01")
    def test_refresh_access_token_when_headers_provided(self, mocker):
        expected_headers = {
            "Authorization": "Bearer some_access_token",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ config['refresh_token'] }}",
            config=config,
            scopes=["scope1", "scope2"],
            token_expiry_date="{{ config['token_expiry_date'] }}",
            refresh_request_headers=expected_headers,
            parameters={},
        )

        resp.status_code = 200
        mocker.patch.object(
            resp, "json", return_value={"access_token": "access_token", "expires_in": 1000}
        )
        mocked_request = mocker.patch.object(
            requests, "request", side_effect=mock_request, autospec=True
        )
        access_token, token_expiry_date = oauth.refresh_access_token()

        assert access_token == "access_token"
        assert token_expiry_date == ab_datetime_now() + timedelta(seconds=1000)

        assert mocked_request.call_args.kwargs["headers"] == expected_headers

    def test_refresh_access_token_missing_access_token(self, mocker):
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ config['refresh_token'] }}",
            config=config,
            scopes=["scope1", "scope2"],
            token_expiry_date="{{ config['token_expiry_date'] }}",
            refresh_request_body={
                "custom_field": "{{ config['custom_field'] }}",
                "another_field": "{{ config['another_field'] }}",
                "scopes": ["no_override"],
            },
            parameters={},
        )

        resp.status_code = 200
        mocker.patch.object(resp, "json", return_value={"expires_in": 1000})
        mocker.patch.object(requests, "request", side_effect=mock_request, autospec=True)
        with pytest.raises(Exception):
            oauth.refresh_access_token()

    @pytest.mark.parametrize(
        "timestamp, expected_date",
        [
            (1640995200, "2022-01-01T00:00:00Z"),
            ("1650758400", "2022-04-24T00:00:00Z"),
        ],
        ids=["timestamp_as_integer", "timestamp_as_integer_inside_string"],
    )
    def test_initialize_declarative_oauth_with_token_expiry_date_as_timestamp(
        self, timestamp, expected_date
    ):
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            token_expiry_date=timestamp,
            access_token_value="some_access_token",
            refresh_token="some_refresh_token",
            config={
                "refresh_endpoint": "refresh_end",
                "client_id": "some_client_id",
                "client_secret": "some_client_secret",
            },
            parameters={},
            grant_type="client_credentials",
        )
        assert isinstance(oauth._token_expiry_date, AirbyteDateTime)
        assert oauth.get_token_expiry_date() == ab_datetime_parse(expected_date)

    @freezegun.freeze_time("2022-01-01")
    def test_given_no_access_token_but_expiry_in_the_future_when_refresh_token_then_fetch_access_token(
        self,
    ) -> None:
        expiry_date = ab_datetime_now().add(timedelta(days=1))
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="https://refresh_endpoint.com/",
            client_id="some_client_id",
            client_secret="some_client_secret",
            token_expiry_date=expiry_date.isoformat(),
            refresh_token="some_refresh_token",
            config={},
            parameters={},
            grant_type="client",
        )

        with HttpMocker() as http_mocker:
            http_mocker.post(
                HttpRequest(
                    url="https://refresh_endpoint.com/",
                    body="grant_type=client&client_id=some_client_id&client_secret=some_client_secret&refresh_token=some_refresh_token",
                ),
                HttpResponse(
                    body=json.dumps({"access_token": "new_access_token", "expires_in": 1000})
                ),
            )
            oauth.get_access_token()

        assert oauth.access_token == "new_access_token"
        assert oauth._token_expiry_date == ab_datetime_now() + timedelta(seconds=1000)

    @freezegun.freeze_time("2022-01-01")
    @pytest.mark.parametrize(
        "initial_expiry_date_delta, expected_new_expiry_date_delta, expected_access_token",
        [
            (timedelta(days=1), timedelta(days=1), "some_access_token"),
            (timedelta(days=-1), timedelta(hours=1), "new_access_token"),
            (None, timedelta(hours=1), "new_access_token"),
        ],
        ids=[
            "initial_expiry_date_in_future",
            "initial_expiry_date_in_past",
            "no_initial_expiry_date",
        ],
    )
    def test_no_expiry_date_provided_by_auth_server(
        self,
        initial_expiry_date_delta,
        expected_new_expiry_date_delta,
        expected_access_token,
    ) -> None:
        initial_expiry_date = (
            ab_datetime_now().add(initial_expiry_date_delta).isoformat()
            if initial_expiry_date_delta
            else None
        )
        expected_new_expiry_date = ab_datetime_now().add(expected_new_expiry_date_delta)
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="https://refresh_endpoint.com/",
            client_id="some_client_id",
            client_secret="some_client_secret",
            token_expiry_date=initial_expiry_date,
            access_token_value="some_access_token",
            refresh_token="some_refresh_token",
            config={},
            parameters={},
            grant_type="client",
        )

        with HttpMocker() as http_mocker:
            http_mocker.post(
                HttpRequest(
                    url="https://refresh_endpoint.com/",
                    body="grant_type=client&client_id=some_client_id&client_secret=some_client_secret&refresh_token=some_refresh_token",
                ),
                HttpResponse(body=json.dumps({"access_token": "new_access_token"})),
            )
            oauth.get_access_token()

        assert oauth.access_token == expected_access_token
        assert oauth._token_expiry_date == expected_new_expiry_date

    @pytest.mark.parametrize(
        "expires_in_response, token_expiry_date_format",
        [
            ("2020-01-02T00:00:00Z", "YYYY-MM-DDTHH:mm:ss[Z]"),
            ("2020-01-02T00:00:00.000000+00:00", "YYYY-MM-DDTHH:mm:ss.SSSSSSZ"),
            ("2020-01-02", "YYYY-MM-DD"),
        ],
        ids=["rfc3339", "iso8601", "simple_date"],
    )
    @freezegun.freeze_time("2020-01-01")
    def test_refresh_access_token_expire_format(
        self, mocker, expires_in_response, token_expiry_date_format
    ):
        next_day = "2020-01-02T00:00:00Z"
        config.update(
            {"token_expiry_date": (ab_datetime_parse(next_day) - timedelta(days=2)).isoformat()}
        )
        message_repository = Mock()
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ config['refresh_token'] }}",
            config=config,
            scopes=["scope1", "scope2"],
            token_expiry_date="{{ config['token_expiry_date'] }}",
            token_expiry_date_format=token_expiry_date_format,
            token_expiry_is_time_of_expiration=True,
            refresh_request_body={
                "custom_field": "{{ config['custom_field'] }}",
                "another_field": "{{ config['another_field'] }}",
                "scopes": ["no_override"],
            },
            message_repository=message_repository,
            parameters={},
        )

        resp.status_code = 200
        mocker.patch.object(
            resp,
            "json",
            return_value={"access_token": "access_token", "expires_in": expires_in_response},
        )
        mocker.patch.object(requests, "request", side_effect=mock_request, autospec=True)
        token = oauth.get_access_token()
        assert "access_token" == token
        assert oauth.get_token_expiry_date() == ab_datetime_parse(next_day)
        assert message_repository.log_message.call_count == 1

    @pytest.mark.parametrize(
        "expires_in_response, next_day, raises",
        [
            (86400, "2020-01-02T00:00:00Z", False),
            (86400.1, "2020-01-02T00:00:00Z", False),
            ("86400", "2020-01-02T00:00:00Z", False),
            ("86400.1", "2020-01-02T00:00:00Z", False),
            ("2020-01-02T00:00:00Z", "2020-01-02T00:00:00Z", True),
        ],
        ids=[
            "time_in_seconds",
            "time_in_seconds_float",
            "time_in_seconds_str",
            "time_in_seconds_str_float",
            "invalid",
        ],
    )
    @freezegun.freeze_time("2020-01-01")
    def test_set_token_expiry_date_no_format(self, mocker, expires_in_response, next_day, raises):
        config.update(
            {"token_expiry_date": (ab_datetime_parse(next_day) - timedelta(days=2)).isoformat()}
        )
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ config['refresh_token'] }}",
            config=config,
            scopes=["scope1", "scope2"],
            refresh_request_body={
                "custom_field": "{{ config['custom_field'] }}",
                "another_field": "{{ config['another_field'] }}",
                "scopes": ["no_override"],
            },
            parameters={},
        )

        resp.status_code = 200
        mocker.patch.object(
            resp,
            "json",
            return_value={"access_token": "access_token", "expires_in": expires_in_response},
        )
        mocker.patch.object(requests, "request", side_effect=mock_request, autospec=True)
        if raises:
            with pytest.raises(ValueError):
                oauth.get_access_token()
        else:
            token = oauth.get_access_token()
            assert "access_token" == token
            assert oauth.get_token_expiry_date() == ab_datetime_parse(next_day)

    @freezegun.freeze_time("2022-01-01")
    def test_custom_component_returning_raw_expires_in(self):
        """Custom components written before 6.45.5 (e.g. source-okta) return the raw `expires_in`."""

        class CustomOauth2Authenticator(DeclarativeOauth2Authenticator):
            def refresh_access_token(self):
                return "access_token", 948

        oauth = CustomOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            parameters=parameters,
        )

        assert oauth.get_access_token() == "access_token"
        assert oauth.get_access_token() == "access_token"
        assert oauth.get_token_expiry_date() == ab_datetime_now() + timedelta(seconds=948)

    def test_custom_component_returning_unparseable_expires_in_stores_it_as_is(self):
        class CustomOauth2Authenticator(DeclarativeOauth2Authenticator):
            def refresh_access_token(self):
                return "access_token", None

        oauth = CustomOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            parameters=parameters,
        )

        assert oauth.get_access_token() == "access_token"
        assert oauth.get_token_expiry_date() is None

    @freezegun.freeze_time("2022-01-01")
    def test_custom_component_parse_token_expiration_date_override_only_gets_raw_values(
        self, mocker
    ):
        parsed = []

        class CustomOauth2Authenticator(DeclarativeOauth2Authenticator):
            def _parse_token_expiration_date(self, value):
                parsed.append(value)
                return ab_datetime_now() + timedelta(seconds=int(value))

        oauth = CustomOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            parameters=parameters,
        )
        resp.status_code = 200
        mocker.patch.object(
            resp, "json", return_value={"access_token": "access_token", "expires_in": 948}
        )
        mocker.patch.object(requests, "request", side_effect=mock_request, autospec=True)

        assert oauth.get_access_token() == "access_token"
        assert oauth.get_access_token() == "access_token"
        assert parsed == [948]
        assert oauth.get_token_expiry_date() == ab_datetime_now() + timedelta(seconds=948)

    @freezegun.freeze_time("2022-01-01")
    def test_profile_assertion(self, mocker):
        with HttpMocker() as http_mocker:
            jwt = JwtAuthenticator(
                config={},
                parameters={},
                secret_key="test",
                algorithm="HS256",
                token_duration=1000,
                typ="JWT",
                iss="iss",
            )

            mocker.patch(
                "airbyte_cdk.sources.declarative.auth.jwt.JwtAuthenticator.token",
                new_callable=lambda: "token",
            )

            oauth = DeclarativeOauth2Authenticator(
                token_refresh_endpoint="https://refresh_endpoint.com/",
                config=config,
                parameters={},
                profile_assertion=jwt,
                use_profile_assertion=True,
            )
            http_mocker.post(
                HttpRequest(
                    url="https://refresh_endpoint.com/",
                    body="grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion=token",
                ),
                HttpResponse(body=json.dumps({"access_token": "access_token", "expires_in": 1000})),
            )

            token = oauth.refresh_access_token()

        assert ("access_token", ab_datetime_now().add(timedelta(seconds=1000))) == token

        filtered = filter_secrets("access_token")
        assert filtered == "****"

    def test_error_handling(self, mocker):
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ config['refresh_token'] }}",
            config=config,
            scopes=["scope1", "scope2"],
            refresh_request_body={
                "custom_field": "{{ config['custom_field'] }}",
                "another_field": "{{ config['another_field'] }}",
                "scopes": ["no_override"],
            },
            parameters={},
        )
        resp.status_code = 400
        mocker.patch.object(
            resp, "json", return_value={"access_token": "access_token", "expires_in": 123}
        )
        mocker.patch.object(requests, "request", side_effect=mock_request, autospec=True)
        with pytest.raises(requests.exceptions.HTTPError) as e:
            oauth.refresh_access_token()
            assert e.value.errno == 400

    def test_refresh_access_token_rejected_surfaces_provider_error_and_redacts(self, requests_mock):
        """The declarative authenticator (what manifest connectors use) carries the provider's own
        error code into the user-facing message and never the interpolated credentials."""
        update_secrets([])
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            parameters=parameters,
            # The defaults the component factory applies when a manifest sets none of these.
            refresh_token_error_status_codes=(400,),
            refresh_token_error_key="error",
            refresh_token_error_values=("invalid_grant", "invalid_permissions"),
        )
        requests_mock.post(
            config["refresh_endpoint"],
            status_code=400,
            json={
                "error": "invalid_grant",
                "error_description": (
                    f"AADSTS50173: Rejected {parameters['refresh_token']} for {config['client_secret']}. "
                    "The provided grant has expired due to it being revoked, a fresh auth token is "
                    "needed.\r\nTrace ID: 00000000-0000-0000-0000-000000000000"
                ),
            },
        )

        with pytest.raises(AirbyteTracedException) as exc_info:
            oauth.refresh_access_token()

        assert exc_info.value.failure_type == FailureType.config_error
        assert exc_info.value.message.startswith(
            "Refresh token was rejected by the OAuth provider (invalid, expired, or already used)"
        )
        # Only the provider code is surfaced, so the echoed credentials cannot reach the
        # user-facing message at all -- they are absent by construction, not merely masked.
        assert exc_info.value.message.endswith("Provider error: invalid_grant: AADSTS50173")
        assert "****" not in exc_info.value.message
        assert "Rejected" not in exc_info.value.message
        assert "Trace ID" not in exc_info.value.message
        # The internal message keeps the full body with both credentials redacted.
        assert exc_info.value.internal_message.count("****") == 2
        assert "Trace ID" in exc_info.value.internal_message
        for message in (exc_info.value.message, exc_info.value.internal_message):
            assert parameters["refresh_token"] not in message
            assert config["client_secret"] not in message

    def test_refresh_access_token_rejected_uses_configured_message(self, requests_mock):
        oauth = DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            parameters=parameters,
            refresh_token_error_status_codes=(400,),
            refresh_token_error_key="error",
            refresh_token_error_values=("invalid_grant", "invalid_permissions"),
            refresh_token_error_messages={"AADSTS50173": "Configured guidance."},
        )
        requests_mock.post(
            config["refresh_endpoint"],
            status_code=400,
            json={
                "error": "invalid_grant",
                "error_description": "AADSTS50173: Grant revoked.\r\nTrace ID: x",
            },
        )

        with pytest.raises(AirbyteTracedException) as exc_info:
            oauth.refresh_access_token()

        assert exc_info.value.message == (
            "Configured guidance. Provider error: invalid_grant: AADSTS50173"
        )
        assert exc_info.value.failure_type == FailureType.config_error


def mock_request(method, url, data, headers, **kwargs):
    if url == "https://refresh_endpoint.com":
        return resp
    raise Exception(
        f"Error while refreshing access token with request: {method}, {url}, {data}, {headers}"
    )


class TestOauth2AuthenticatorTransientErrorHandling:
    """Tests for transient network error handling during OAuth token refresh."""

    def _create_authenticator(self):
        return DeclarativeOauth2Authenticator(
            token_refresh_endpoint="{{ config['refresh_endpoint'] }}",
            client_id="{{ config['client_id'] }}",
            client_secret="{{ config['client_secret'] }}",
            refresh_token="{{ parameters['refresh_token'] }}",
            config=config,
            token_expiry_date="{{ config['token_expiry_date'] }}",
            parameters=parameters,
        )

    @pytest.mark.parametrize(
        "exception_class",
        [
            requests.exceptions.ConnectionError,
            requests.exceptions.ConnectTimeout,
            requests.exceptions.ReadTimeout,
        ],
        ids=["ConnectionError", "ConnectTimeout", "ReadTimeout"],
    )
    def test_transient_network_error_wrapped_as_transient_error(self, exception_class):
        """Transient network errors during OAuth refresh are wrapped in AirbyteTracedException with transient_error."""
        oauth = self._create_authenticator()
        with patch.object(
            oauth, "_make_handled_request", side_effect=exception_class("connection reset")
        ):
            with pytest.raises(AirbyteTracedException) as exc_info:
                oauth.refresh_access_token()

            assert exc_info.value.failure_type == FailureType.transient_error
            assert "network error" in exc_info.value.message.lower()

    def test_connection_error_is_retried_before_raising(self, mocker):
        """ConnectionError triggers backoff retries in _make_handled_request before propagating."""
        oauth = self._create_authenticator()

        call_count = 0

        def request_side_effect(**kwargs):
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise requests.exceptions.ConnectionError("connection reset by peer")
            mock_response = Mock(spec=requests.Response)
            mock_response.ok = True
            mock_response.json.return_value = {"access_token": "token_value", "expires_in": 3600}
            return mock_response

        mocker.patch("requests.request", side_effect=request_side_effect)
        # Patch backoff to avoid actual delays in tests
        mocker.patch("time.sleep")

        token, _ = oauth.refresh_access_token()
        assert token == "token_value"
        assert call_count == 3

    def test_generic_exception_wrapped_as_system_error(self, mocker):
        """Generic exceptions during OAuth refresh are wrapped in AirbyteTracedException with system_error."""
        oauth = self._create_authenticator()
        mocker.patch("requests.request", side_effect=ValueError("unexpected parsing error"))
        mocker.patch("time.sleep")

        with pytest.raises(AirbyteTracedException) as exc_info:
            oauth.refresh_access_token()

        assert exc_info.value.failure_type == FailureType.system_error
        assert "OAuth access token refresh request failed" in exc_info.value.message
