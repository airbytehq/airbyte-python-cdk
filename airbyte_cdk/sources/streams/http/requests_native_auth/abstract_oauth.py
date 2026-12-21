#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#

import logging
import re
import threading
from abc import abstractmethod
from datetime import datetime, timedelta
from json import JSONDecodeError, dumps
from typing import Any, List, Mapping, MutableMapping, Optional, Tuple, Union

import backoff
import requests
from requests.auth import AuthBase

from airbyte_cdk.models import FailureType, Level
from airbyte_cdk.sources.http_logger import format_http_message
from airbyte_cdk.sources.message import MessageRepository, NoopMessageRepository
from airbyte_cdk.utils import AirbyteTracedException
from airbyte_cdk.utils.airbyte_secrets_utils import add_to_secrets, filter_secrets
from airbyte_cdk.utils.datetime_helpers import AirbyteDateTime, ab_datetime_now, ab_datetime_parse

from ..exceptions import DefaultBackoffException

logger = logging.getLogger("airbyte")
_NOOP_MESSAGE_REPOSITORY = NoopMessageRepository()

# Provider error codes that lead `error_description`, e.g. Microsoft Entra's `AADSTS50173`.
# Only the code is appended to the user-facing message: it is the entire grouping key, and unlike
# the surrounding prose it is identical on every attempt at the same failure.
_PROVIDER_ERROR_CODE_PATTERN = re.compile(r"^[A-Za-z]{3,}\d{4,}\b")
_REFRESH_TOKEN_REJECTED_GUIDANCE = (
    "Refresh token was rejected by the OAuth provider (invalid, expired, or already used). "
    "Re-authenticate this source's credentials in its connection settings."
)
# Upper bound on the provider-controlled text appended to the user-facing message. Both the
# RFC 6749 `error` token and the extracted code come from the provider, so both are still capped.
# The longest standard token (`unsupported_grant_type`, 22) plus a 7-digit provider code is 37
# characters, so this leaves roughly 2x headroom while still bounding a misbehaving provider.
_PROVIDER_ERROR_DETAIL_MAX_LENGTH = 64
# How much of the raw provider response is kept in the internal message, which is logged and is not
# shown to the user.
_PROVIDER_ERROR_RESPONSE_MAX_LENGTH = 1000


class ResponseKeysMaxRecurtionReached(AirbyteTracedException):
    """
    Raised when the max level of recursion is reached, when trying to
    find-and-get the target key, during the `_make_handled_request`
    """


class AbstractOauth2Authenticator(AuthBase):
    """
    Abstract class for an OAuth authenticators that implements the OAuth token refresh flow. The authenticator
    is designed to generically perform the refresh flow without regard to how config fields are get/set by
    delegating that behavior to the classes implementing the interface.
    """

    _NO_STREAM_NAME = None

    # Class-level lock to prevent concurrent token refresh across multiple authenticator instances.
    # This is necessary because multiple streams may share the same OAuth credentials (refresh token)
    # through the connector config. Without this lock, concurrent refresh attempts can cause race
    # conditions where one stream successfully refreshes the token while others fail because the
    # refresh token has been invalidated (especially for single-use refresh tokens).
    _token_refresh_lock = threading.RLock()

    def __init__(
        self,
        refresh_token_error_status_codes: Tuple[int, ...] = (),
        refresh_token_error_key: str = "",
        refresh_token_error_values: Tuple[str, ...] = (),
        refresh_token_error_messages: Optional[Mapping[str, str]] = None,
    ) -> None:
        """
        If all of refresh_token_error_status_codes, refresh_token_error_key, and refresh_token_error_values are set,
        then http errors with such params will be wrapped in AirbyteTracedException.
        refresh_token_error_messages maps fixed provider error strings to fixed user-facing messages.
        """
        self._refresh_token_error_status_codes = refresh_token_error_status_codes
        self._refresh_token_error_key = refresh_token_error_key
        self._refresh_token_error_values = refresh_token_error_values
        self._refresh_token_error_messages: Mapping[str, str] = dict(
            refresh_token_error_messages or {}
        )

    def __call__(self, request: requests.PreparedRequest) -> requests.PreparedRequest:
        """Attach the HTTP headers required to authenticate on the HTTP request"""
        request.headers.update(self.get_auth_header())
        return request

    @property
    def _is_access_token_flow(self) -> bool:
        return self.get_token_refresh_endpoint() is None and self.access_token is not None

    @property
    def token_expiry_is_time_of_expiration(self) -> bool:
        """
        Indicates that the Token Expiry returns the date until which the token will be valid, not the amount of time it will be valid.
        """

        return False

    @property
    def token_expiry_date_format(self) -> Optional[str]:
        """
        Format of the datetime; exists it if expires_in is returned as the expiration datetime instead of seconds until it expires
        """

        return None

    def get_auth_header(self) -> Mapping[str, Any]:
        """HTTP header to set on the requests"""
        token = self.access_token if self._is_access_token_flow else self.get_access_token()
        return {"Authorization": f"Bearer {token}"}

    def get_access_token(self) -> str:
        """
        Returns the access token.

        This method uses double-checked locking to ensure thread-safe token refresh.
        When multiple threads (streams) detect an expired token simultaneously, only one
        will perform the refresh while others wait. After acquiring the lock, the token
        expiry is re-checked to avoid redundant refresh attempts.
        """
        if self.token_has_expired():
            with self._token_refresh_lock:
                # Double-check after acquiring lock - another thread may have already refreshed
                if self.token_has_expired():
                    self.refresh_and_set_access_token()

        return self.access_token

    def _current_access_token_or_none(self) -> Optional[str]:
        """The current access token, or None when the implementation has none to report
        (e.g., a declarative authenticator whose token has not been initialized yet)."""
        try:
            return self.access_token
        except Exception:
            return None

    def refresh_and_set_access_token(self) -> None:
        """Force refresh the access token and update internal state.

        Refreshes regardless of expiry, serialized on the class-level refresh lock. If another
        thread using this same authenticator instance replaced the access token while this one
        waited for the lock, the refresh is skipped and the request is retried with that token.
        `SingleUseRefreshTokenOauth2Authenticator` reads `access_token` from the connector config
        shared by all stream instances, so the early return also covers separate instances there.
        Only per-instance token authenticators (base and declarative) are limited to same-instance
        detection; the Authorization-header check in `HttpClient._handle_error_resolution` covers
        the rest by skipping the forced refresh when the rejected request's token was already
        replaced.
        Subclasses may override this to handle additional state updates (e.g., persisting new
        refresh tokens).
        """
        token_before_waiting = self._current_access_token_or_none()
        with self._token_refresh_lock:
            if self._current_access_token_or_none() != token_before_waiting:
                return
            token, expires_in = self.refresh_access_token()
            self.access_token = token
            self.set_token_expiry_date(expires_in)

    def token_has_expired(self) -> bool:
        """Returns True if the token is expired"""
        return ab_datetime_now() > self.get_token_expiry_date()

    def _build_standard_refresh_args(self) -> MutableMapping[str, Any]:
        """Build the standard OAuth refresh args (grant_type, refresh_token, client
        credentials, scopes, plus any user-configured `refresh_request_body` extras).

        Used by both `build_refresh_request_body()` and
        `build_refresh_request_query_params()` so the same set of args can be emitted
        in either the body or the URL query string depending on
        `should_send_refresh_request_as_query_params()`.

        Client credentials (client_id and client_secret) are excluded when
        `refresh_request_headers` contains an `Authorization` header (e.g. Basic
        auth). This is required by OAuth providers like Gong that expect credentials
        ONLY in the Authorization header and reject requests that include them in
        both places.
        """
        headers = self.get_refresh_request_headers()
        credentials_in_header = headers and "Authorization" in headers
        include_client_credentials = not credentials_in_header

        payload: MutableMapping[str, Any] = {
            self.get_grant_type_name(): self.get_grant_type(),
        }

        if include_client_credentials:
            payload[self.get_client_id_name()] = self.get_client_id()
            payload[self.get_client_secret_name()] = self.get_client_secret()

        payload[self.get_refresh_token_name()] = self.get_refresh_token()

        if self.get_scopes():
            payload["scopes"] = self.get_scopes()

        if self.get_refresh_request_body():
            for key, val in self.get_refresh_request_body().items():
                # Existing oauth args take precedence over custom configured fields.
                if key not in payload:
                    payload[key] = val

        return payload

    def build_refresh_request_body(self) -> Mapping[str, Any]:
        """Returns the request body to set on the refresh request.

        When `should_send_refresh_request_as_query_params()` is `True`, the standard
        refresh args are emitted on the URL query string instead and this method
        returns an empty body. This supports OAuth providers like Gong that document
        their refresh endpoint as a `POST` with parameters on the URL query string
        and an empty body.
        """
        if self.should_send_refresh_request_as_query_params():
            return {}
        return self._build_standard_refresh_args()

    def build_refresh_request_headers(self) -> Mapping[str, Any] | None:
        """
        Returns the request headers to set on the refresh request

        """
        headers = self.get_refresh_request_headers()
        return headers if headers else None

    def build_refresh_request_query_params(self) -> Mapping[str, Any] | None:
        """Returns the URL query string parameters to set on the refresh request.

        When `should_send_refresh_request_as_query_params()` is `True`, the standard
        refresh args (grant_type, refresh_token, client credentials, scopes, plus
        any user-configured `refresh_request_body` extras) are returned here and
        `build_refresh_request_body()` returns an empty body.

        Returns `None` otherwise so existing authenticators retain their previous
        behavior (no query params on the refresh URL).
        """
        if not self.should_send_refresh_request_as_query_params():
            return None
        return self._build_standard_refresh_args()

    def refresh_access_token(self) -> Tuple[str, AirbyteDateTime]:
        """
        Returns the refresh token and its expiration datetime

        :return: a tuple of (access_token, token_lifespan)
        """
        try:
            response_json = self._make_handled_request()
        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.ConnectTimeout,
            requests.exceptions.ReadTimeout,
        ) as e:
            raise AirbyteTracedException(
                message="OAuth access token refresh request failed due to a network error.",
                internal_message=f"Network error during OAuth token refresh after retries were exhausted: {e}",
                failure_type=FailureType.transient_error,
            ) from e
        self._ensure_access_token_in_response(response_json)

        return (
            self._extract_access_token(response_json),
            self._extract_token_expiry_date(response_json),
        )

    # ----------------
    # PRIVATE METHODS
    # ----------------

    def _default_token_expiry_date(self) -> AirbyteDateTime:
        """
        Returns the default token expiry date
        """
        # 1 hour was chosen as a middle ground to avoid unnecessary frequent refreshes and token expiration
        default_token_expiry_duration_hours = 1  # 1 hour
        return ab_datetime_now() + timedelta(hours=default_token_expiry_duration_hours)

    @staticmethod
    def _parse_error_response_content(
        response: Optional[requests.Response],
    ) -> Optional[Mapping[str, Any]]:
        """
        Best-effort parse of an error response body as a JSON object.

        Returns `None` when the response is missing, empty, not valid JSON, or not a JSON object,
        so that callers can degrade gracefully instead of raising a new exception while they are
        already handling an error.
        """
        if response is None:
            return None
        try:
            content = response.json()
        except (JSONDecodeError, ValueError):
            return None
        return content if isinstance(content, Mapping) else None

    def _redact_credentials(self, value: str) -> str:
        """
        Redact credential material from a string before it is logged or surfaced to the user.

        Only response bodies are passed here, so request headers (including `Authorization`) are
        never echoed. On top of the config secrets already tracked by the CDK, the authenticator's
        own refresh token and client secret are redacted explicitly, in case a provider echoes the
        submitted credentials back in its error payload.
        """
        redacted = filter_secrets(value)
        for get_credential in (self.get_refresh_token, self.get_client_secret):
            try:
                credential = get_credential()
            except Exception:
                # Never let redaction itself fail the error path we are already in.
                continue
            if credential and isinstance(credential, str):
                redacted = redacted.replace(credential, "****")
        return redacted

    @staticmethod
    def _truncate(value: str, max_length: int) -> str:
        return value if len(value) <= max_length else value[:max_length] + "..."

    @staticmethod
    def _extract_provider_error_code(
        response_content: Optional[Mapping[str, Any]],
    ) -> Optional[str]:
        if not response_content:
            return None
        description = response_content.get("error_description")
        if isinstance(description, str):
            code_match = _PROVIDER_ERROR_CODE_PATTERN.match(description.strip())
            if code_match:
                return code_match.group()
        return None

    def _get_refresh_token_error_message(
        self, response_content: Optional[Mapping[str, Any]]
    ) -> Optional[str]:
        if not self._refresh_token_error_messages or not response_content:
            return None
        candidates = [self._extract_provider_error_code(response_content)]
        for key in ("error_description", "error"):
            value = response_content.get(key)
            if isinstance(value, str):
                candidates.append(" ".join(value.split()))
        for candidate in candidates:
            if candidate and candidate in self._refresh_token_error_messages:
                return self._refresh_token_error_messages[candidate]
        return None

    def _build_provider_error_detail(
        self, response_content: Optional[Mapping[str, Any]]
    ) -> Optional[str]:
        """
        Build a short, deterministic provider error detail for the user-facing message.

        Only the standard OAuth 2.0 `error` field (RFC 6749 section 5.2) and the provider error
        code leading `error_description` are used. Both are stable for a given failure, so the same
        failure produces a byte-identical message on every attempt and the platform groups them
        into a single failure summary. The description prose is deliberately excluded because it
        can contain per-request values, which would make the grouping key unbounded. The full
        response body is preserved in the internal message, which is logged. Which provider errors
        reach this path at all is set by the authenticator's `refresh_token_error_*` configuration.
        """
        if not response_content:
            return None
        parts = []
        error = response_content.get("error")
        if isinstance(error, str) and error.strip():
            parts.append(" ".join(error.split()))
        provider_error_code = self._extract_provider_error_code(response_content)
        if provider_error_code:
            parts.append(provider_error_code)
        if not parts:
            return None
        return self._truncate(
            self._redact_credentials(": ".join(parts)), _PROVIDER_ERROR_DETAIL_MAX_LENGTH
        )

    def _build_provider_response_info(self, exception: requests.exceptions.RequestException) -> str:
        """
        Build the full provider response detail for the internal message, which goes to the logs.
        """
        if exception.response is None:
            return self._redact_credentials(str(exception))
        text = exception.response.text
        try:
            content = exception.response.json()
            if isinstance(content, (dict, list)):
                # Re-serialized from the parsed body: token fields are masked by name, and a JSON
                # escape in the raw text (e.g. `\/` for `/`) cannot hide a registered secret.
                text = dumps(
                    self._redact_token_fields(
                        content, {self.get_access_token_name(), self.get_refresh_token_name()}
                    )
                )
        except Exception:
            # Never let redaction itself fail the error path we are already in.
            pass
        body = self._truncate(self._redact_credentials(text), _PROVIDER_ERROR_RESPONSE_MAX_LENGTH)
        return f"HTTP {exception.response.status_code}: {body}"

    def _wrap_refresh_token_exception(
        self,
        exception: requests.exceptions.RequestException,
        response_content: Optional[Mapping[str, Any]] = None,
    ) -> bool:
        """
        Wraps and handles exceptions that occur during the refresh token process.

        This method checks if the provided exception is related to a refresh token error
        by examining the response status code and specific error content.

        Args:
            exception (requests.exceptions.RequestException): The exception raised during the request.
            response_content (Optional[Mapping[str, Any]]): The already-parsed response body, when
                the caller has one, so the body is not parsed twice. Parsed on demand otherwise.

        Returns:
            bool: True if the exception is related to a refresh token error, False otherwise.
        """
        if exception.response is None:
            return False
        exception_content = (
            response_content
            if response_content is not None
            else self._parse_error_response_content(exception.response)
        )
        if exception_content is None:
            return False
        return (
            exception.response.status_code in self._refresh_token_error_status_codes
            and exception_content.get(self._refresh_token_error_key)
            in self._refresh_token_error_values
        )

    @backoff.on_exception(
        backoff.expo,
        (
            DefaultBackoffException,
            requests.exceptions.ConnectionError,
            requests.exceptions.ConnectTimeout,
            requests.exceptions.ReadTimeout,
        ),
        on_backoff=lambda details: logger.info(
            f"Caught retryable error after {details['tries']} tries. Waiting {details['wait']} seconds then retrying..."
        ),
        max_time=300,
    )
    def _make_handled_request(self) -> Any:
        """
        Makes a handled HTTP request to refresh an OAuth token.

        This method sends a POST request to the token refresh endpoint with the necessary
        headers and body to obtain a new access token. It handles various exceptions that
        may occur during the request and logs the response for troubleshooting purposes.

        Returns:
            Mapping[str, Any]: The JSON response from the token refresh endpoint.

        Raises:
            DefaultBackoffException: If the response status code is 429 (Too Many Requests)
                                     or any 5xx server error.
            AirbyteTracedException: If the refresh token is invalid or expired, prompting
                                    re-authentication.
            Exception: For any other exceptions that occur during the request.
        """
        try:
            response = requests.request(
                method="POST",
                url=self.get_token_refresh_endpoint(),  # type: ignore # returns None, if not provided, but str | bytes is expected.
                data=self.build_refresh_request_body(),
                headers=self.build_refresh_request_headers(),
                params=self.build_refresh_request_query_params(),
            )

            if not response.ok:
                # log the response even if the request failed for troubleshooting purposes
                self._log_response(response)
                response.raise_for_status()

            response_json = response.json()

            # Registered before any logging, including the 2xx error branch below, so a token in
            # the response is redacted from the logs and from the error's internal message.
            for extract_token in (self._extract_access_token, self._extract_refresh_token):
                try:
                    token = extract_token(response_json)
                except ResponseKeysMaxRecurtionReached:
                    continue
                if token:
                    add_to_secrets(token)

            if self._is_refresh_token_error_response(response, response_json):
                # Some providers report a rejected refresh token in the body of a 2xx response.
                # Raising here sends it down the same path as an error status.
                self._log_response(response, response_data=response_json)
                raise requests.exceptions.HTTPError(
                    f"Token refresh response with HTTP {response.status_code} reports an error.",
                    response=response,
                )

            self._log_response(response, response_data=response_json)

            return response_json
        except requests.exceptions.RequestException as e:
            if e.response is not None:
                if e.response.status_code == 429 or e.response.status_code >= 500:
                    raise DefaultBackoffException(
                        request=e.response.request,
                        response=e.response,
                        failure_type=FailureType.transient_error,
                    )
            error_content = self._parse_error_response_content(e.response)
            if self._wrap_refresh_token_exception(e, response_content=error_content):
                # Configured messages are fixed connector strings for failure-summary grouping.
                message = (
                    self._get_refresh_token_error_message(error_content)
                    or _REFRESH_TOKEN_REJECTED_GUIDANCE
                )
                provider_error_detail = self._build_provider_error_detail(error_content)
                if provider_error_detail:
                    # The provider's own diagnostic is what tells apart otherwise identical-looking
                    # failures (revoked grant vs. misconfigured client vs. Conditional Access), so
                    # a short form of it is appended after the actionable guidance.
                    message = f"{message} Provider error: {provider_error_detail}"
                raise AirbyteTracedException(
                    internal_message=(
                        "Refresh token rejected by the OAuth token endpoint. "
                        f"{self._build_provider_response_info(e)}"
                    ),
                    message=message,
                    failure_type=FailureType.config_error,
                ) from e
            raise
        except Exception as e:
            raise AirbyteTracedException(
                message="OAuth access token refresh request failed.",
                internal_message=f"Unexpected error during OAuth token refresh: {e}",
                failure_type=FailureType.system_error,
            ) from e

    def _is_refresh_token_error_response(
        self, response: requests.Response, response_content: Any
    ) -> bool:
        """
        Whether a successful (2xx) token response is the provider rejecting the refresh token.

        Uses the same `refresh_token_error_*` configuration as an error status does, so nothing
        changes unless a 2xx status is listed in `refresh_token_error_status_codes`. The configured
        status codes are checked first, so neither the status nor the body is read unless the
        connector opted in.
        """
        return (
            bool(self._refresh_token_error_status_codes)
            and response.status_code in self._refresh_token_error_status_codes
            and isinstance(response_content, Mapping)
            and response_content.get(self._refresh_token_error_key)
            in self._refresh_token_error_values
        )

    def _ensure_access_token_in_response(self, response_data: Mapping[str, Any]) -> None:
        """
        Ensures that the access token is present in the response data.

        This method attempts to extract the access token from the provided response data.
        If the access token is not found, it raises an exception indicating that the token
        refresh API response was missing the access token.

        Args:
            response_data (Mapping[str, Any]): The response data from which to extract the access token.

        Raises:
            Exception: If the access token is not found in the response data.
            ResponseKeysMaxRecurtionReached: If the maximum recursion depth is reached while extracting the access token.
        """
        try:
            access_key = self._extract_access_token(response_data)
            if not access_key:
                raise Exception(
                    f"Token refresh API response was missing access token {self.get_access_token_name()}"
                )
        except ResponseKeysMaxRecurtionReached as e:
            raise e

    def _parse_token_expiration_date(self, value: Union[str, int]) -> AirbyteDateTime:
        """
        Parse a string or integer token expiration date into a datetime object. A datetime, which
        `refresh_access_token` returns since 6.45.5, is passed through for setters written earlier.

        :return: expiration datetime
        """
        if isinstance(value, datetime):
            return AirbyteDateTime.from_datetime(value)
        if self.token_expiry_is_time_of_expiration:
            if not self.token_expiry_date_format:
                raise ValueError(
                    f"Invalid token expiry date format {self.token_expiry_date_format}; a string representing the format is required."
                )
            try:
                return ab_datetime_parse(str(value))
            except ValueError as e:
                raise ValueError(f"Invalid token expiry date format: {e}")
        else:
            try:
                # Only accept numeric values (as int/float/string) when no format specified
                seconds = int(float(str(value)))
                return ab_datetime_now() + timedelta(seconds=seconds)
            except (ValueError, TypeError):
                raise ValueError(
                    f"Invalid expires_in value: {value}. Expected number of seconds when no format specified."
                )

    def _extract_access_token(self, response_data: Mapping[str, Any]) -> Any:
        """
        Extracts the access token from the given response data.

        Args:
            response_data (Mapping[str, Any]): The response data from which to extract the access token.

        Returns:
            str: The extracted access token.
        """
        return self._find_and_get_value_from_response(response_data, self.get_access_token_name())

    def _extract_refresh_token(self, response_data: Mapping[str, Any]) -> Any:
        """
        Extracts the refresh token from the given response data.

        Args:
            response_data (Mapping[str, Any]): The response data from which to extract the refresh token.

        Returns:
            str: The extracted refresh token.
        """
        return self._find_and_get_value_from_response(response_data, self.get_refresh_token_name())

    def _extract_token_expiry_date(self, response_data: Mapping[str, Any]) -> AirbyteDateTime:
        """
        Extracts the token_expiry_date, like `expires_in` or `expires_at`, etc from the given response data.

        If the token_expiry_date is not found, it will return an existing token expiry date if set, or a default token expiry date.

        Args:
            response_data (Mapping[str, Any]): The response data from which to extract the token_expiry_date.

        Returns:
            The extracted token_expiry_date or None if not found.
        """
        expires_in = self._find_and_get_value_from_response(
            response_data, self.get_expires_in_name()
        )
        if expires_in is not None:
            return self._parse_token_expiration_date(expires_in)

        # expires_in is None
        existing_expiry_date = self.get_token_expiry_date()
        if existing_expiry_date and not self.token_has_expired():
            return existing_expiry_date

        return self._default_token_expiry_date()

    def _find_and_get_value_from_response(
        self,
        response_data: Mapping[str, Any],
        key_name: str,
        max_depth: int = 5,
        current_depth: int = 0,
    ) -> Any:
        """
        Recursively searches for a specified key in a nested dictionary or list and returns its value if found.

        Args:
            response_data (Mapping[str, Any]): The response data to search through, which can be a dictionary or a list.
            key_name (str): The key to search for in the response data.
            max_depth (int, optional): The maximum depth to search for the key to avoid infinite recursion. Defaults to 5.
            current_depth (int, optional): The current depth of the recursion. Defaults to 0.

        Returns:
            Any: The value associated with the specified key if found, otherwise None.

        Raises:
            AirbyteTracedException: If the maximum recursion depth is reached without finding the key.
        """
        if current_depth > max_depth:
            # this is needed to avoid an inf loop, possible with a very deep nesting observed.
            message = f"The maximum level of recursion is reached. Couldn't find the specified `{key_name}` in the response."
            raise ResponseKeysMaxRecurtionReached(
                internal_message=message, message=message, failure_type=FailureType.config_error
            )

        if isinstance(response_data, dict):
            # get from the root level
            if key_name in response_data:
                return response_data[key_name]

            # get from the nested object
            for _, value in response_data.items():
                result = self._find_and_get_value_from_response(
                    value, key_name, max_depth, current_depth + 1
                )
                if result is not None:
                    return result

        # get from the nested array object
        elif isinstance(response_data, list):
            for item in response_data:
                result = self._find_and_get_value_from_response(
                    item, key_name, max_depth, current_depth + 1
                )
                if result is not None:
                    return result

        return None

    @property
    def _message_repository(self) -> Optional[MessageRepository]:
        """
        The implementation can define a message_repository if it wants debugging logs for HTTP requests
        """
        return _NOOP_MESSAGE_REPOSITORY

    @staticmethod
    def _redact_token_fields(data: Any, token_fields: set[str]) -> Any:
        if isinstance(data, dict):
            return {
                key: (
                    "****"
                    if key in token_fields and isinstance(value, str) and value
                    else AbstractOauth2Authenticator._redact_token_fields(value, token_fields)
                )
                for key, value in data.items()
            }
        if isinstance(data, list):
            return [
                AbstractOauth2Authenticator._redact_token_fields(value, token_fields)
                for value in data
            ]
        return data

    def _log_response(self, response: requests.Response, *, response_data: Any = None) -> None:
        """
        Logs the HTTP response using the message repository if it is available.

        Args:
            response (requests.Response): The HTTP response to log.
            response_data: Parsed JSON from a successful token response.
        """
        if self._message_repository:
            self._message_repository.log_message(
                Level.DEBUG,
                lambda: format_http_message(
                    response,
                    "Refresh token",
                    "Obtains access token",
                    self._NO_STREAM_NAME,
                    is_auxiliary=True,
                    type="AUTH",
                    response_body=(
                        dumps(
                            self._redact_token_fields(
                                response_data,
                                {self.get_access_token_name(), self.get_refresh_token_name()},
                            )
                        )
                        if response_data is not None
                        else None
                    ),
                ),
            )

    # ----------------
    # ABSTR METHODS
    # ----------------

    @abstractmethod
    def get_token_refresh_endpoint(self) -> Optional[str]:
        """Returns the endpoint to refresh the access token"""

    @abstractmethod
    def get_client_id_name(self) -> str:
        """The client id name to authenticate"""

    @abstractmethod
    def get_client_id(self) -> str:
        """The client id to authenticate"""

    @abstractmethod
    def get_client_secret_name(self) -> str:
        """The client secret name to authenticate"""

    @abstractmethod
    def get_client_secret(self) -> str:
        """The client secret to authenticate"""

    @abstractmethod
    def get_refresh_token_name(self) -> str:
        """The refresh token name to authenticate"""

    @abstractmethod
    def get_refresh_token(self) -> Optional[str]:
        """The token used to refresh the access token when it expires"""

    @abstractmethod
    def get_scopes(self) -> List[str]:
        """List of requested scopes"""

    @abstractmethod
    def get_token_expiry_date(self) -> AirbyteDateTime:
        """Expiration date of the access token"""

    @abstractmethod
    def set_token_expiry_date(self, value: AirbyteDateTime) -> None:
        """Setter for access token expiration date"""

    @abstractmethod
    def get_access_token_name(self) -> str:
        """Field to extract access token from in the response"""

    @abstractmethod
    def get_expires_in_name(self) -> str:
        """Returns the expires_in field name"""

    @abstractmethod
    def get_refresh_request_body(self) -> Mapping[str, Any]:
        """Returns the request body to set on the refresh request"""

    @abstractmethod
    def get_refresh_request_headers(self) -> Mapping[str, Any]:
        """Returns the request headers to set on the refresh request"""

    def should_send_refresh_request_as_query_params(self) -> bool:
        """Returns `True` if the standard refresh args should be sent on the URL
        query string instead of in the request body.

        Defaults to `False` so existing authenticators retain their previous
        behavior (params in body, no query params on the refresh URL). Subclasses
        can override this to opt into the URL-query-string shape required by OAuth
        providers like Gong.
        """
        return False

    @abstractmethod
    def get_grant_type(self) -> str:
        """Returns grant_type specified for requesting access_token"""

    @abstractmethod
    def get_grant_type_name(self) -> str:
        """Returns grant_type specified name for requesting access_token"""

    @property
    @abstractmethod
    def access_token(self) -> str:
        """Returns the access token"""

    @access_token.setter
    @abstractmethod
    def access_token(self, value: str) -> str:
        """Setter for the access token"""
