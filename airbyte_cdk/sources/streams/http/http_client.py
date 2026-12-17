#
# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
#

import logging
import os
import threading
import time
import urllib
from dataclasses import dataclass
from pathlib import Path
from time import monotonic
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple, Union

import meteorjson as orjson
import requests
import requests_cache
from requests.auth import AuthBase

from airbyte_cdk.models import (
    AirbyteMessageSerializer,
    AirbyteStreamStatus,
    AirbyteStreamStatusReason,
    AirbyteStreamStatusReasonType,
    FailureType,
    Level,
    StreamDescriptor,
)
from airbyte_cdk.sources.http_config import MAX_CONNECTION_POOL_SIZE
from airbyte_cdk.sources.http_logger import mask_credential_headers
from airbyte_cdk.sources.message import MessageRepository
from airbyte_cdk.sources.streams.call_rate import (
    APIBudget,
    CachedLimiterSession,
    LimiterSession,
    cap_request_timeout,
    deadline_exceeded,
    remaining_time,
)
from airbyte_cdk.sources.streams.http.error_handlers import (
    BackoffStrategy,
    DefaultBackoffStrategy,
    ErrorHandler,
    ErrorMessageParser,
    ErrorResolution,
    HttpStatusErrorHandler,
    JsonErrorMessageParser,
    ResponseAction,
)
from airbyte_cdk.sources.streams.http.exceptions import (
    BaseBackoffException,
    DefaultBackoffException,
    RateLimitBackoffException,
    RequestBodyException,
    UserDefinedBackoffException,
)
from airbyte_cdk.sources.streams.http.page_size_reduction_exception import (
    PageSizeReductionRequiredException,
)
from airbyte_cdk.sources.streams.http.pagination_reset_exception import (
    PaginationResetRequiredException,
)
from airbyte_cdk.sources.streams.http.rate_limiting import (
    http_client_default_backoff_handler,
    rate_limit_default_backoff_handler,
    user_defined_backoff_handler,
)
from airbyte_cdk.sources.streams.http.request_window_split_exception import (
    RequestWindowSplitRequiredException,
)

# Imported from the leaf module rather than the package: `protocols` pulls in nothing from the
# CDK, so this import cannot cycle no matter what else lands in `requests_native_auth` -- an
# authenticator there needing `HttpClient` (as the declarative one does) stays safe.
from airbyte_cdk.sources.streams.http.requests_native_auth.protocols import (
    ResponseAwareAuthenticator,
    TokenRotatingAuthenticator,
)
from airbyte_cdk.sources.streams.http.sync_token_reset_exception import (
    SyncTokenResetRequiredException,
)
from airbyte_cdk.sources.streams.http.tcp_keepalive import TcpKeepaliveHTTPAdapter
from airbyte_cdk.sources.utils.types import JsonType
from airbyte_cdk.utils.airbyte_secrets_utils import filter_secrets
from airbyte_cdk.utils.constants import ENV_REQUEST_CACHE_PATH
from airbyte_cdk.utils.stream_status_utils import (
    as_airbyte_message as stream_status_as_airbyte_message,
)
from airbyte_cdk.utils.traced_exception import AirbyteTracedException

# Backward-compatible deprecated alias. This class was removed in PR #927 but is still
# imported by connectors in the airbyte monorepo. Keep as a simple alias to
# AirbyteTracedException until all downstream usages have been migrated.
MessageRepresentationAirbyteTracedErrors = AirbyteTracedException

BODY_REQUEST_METHODS = ("GET", "POST", "PUT", "PATCH")


def monkey_patched_get_item(self, key):  # type: ignore # this interface is a copy/paste from the requests_cache lib
    """
    requests_cache shares one sqlite3 connection between threads but only takes `self._lock` for
    writes. A read that races another thread on that connection can return an empty value
    (`EOFError: Ran out of input`), raise that thread's result code (`sqlite3.DatabaseError: no more
    rows available`) or, when SQLite is not built in serialized mode, crash the interpreter. Reads
    take the lock too, until requests_cache locks them itself.
    """
    with self._lock, self.connection() as con:
        # Using placeholders here with python 3.12+ and concurrency results in the error:
        # sqlite3.InterfaceError: bad parameter or other API misuse
        cur = con.execute(f"SELECT value FROM {self.table_name} WHERE key='{key}'")
        row = cur.fetchone()
        cur.close()
    if not row:
        raise KeyError(key)

    return self.deserialize(key, row[0])


requests_cache.SQLiteDict.__getitem__ = monkey_patched_get_item  # type: ignore # see the method doc for more information

# Every cache backend HttpClient creates uses this lock. Without REQUEST_CACHE_PATH they all share
# one in-memory database, where a connection using a table another one is writing fails with
# `database table is locked` instead of waiting.
# ponytail: one lock per process, use one lock per sqlite path if contention ever shows
_SQLITE_CACHE_LOCK = threading.RLock()


def _as_auxiliary_request_log(
    log_message: Any, title: Optional[str] = None, description: Optional[str] = None
) -> Any:
    """
    Flag an already-formatted request/response log as an auxiliary request.

    The Connector Builder builds one page per non-auxiliary HTTP log and bounds a slice by the number of those
    pages, so a request that will not produce a page has to be marked here or it inflates that count. The
    Builder also labels its side panel from the log's `title` and `description`, which the formatter filled
    with the wording of an ordinary page, so a caller that knows why the request is auxiliary passes its own
    and the panel does not read as a successful page fetch. The log formatter is connector-supplied and only
    the CDK's own one is guaranteed to have an `http` object, hence the defensive check.
    """
    if isinstance(log_message, dict):
        http = log_message.get("http")
        if isinstance(http, dict):
            http["is_auxiliary"] = True
            if title is not None:
                http["title"] = title
            if description is not None:
                http["description"] = description
    return log_message


@dataclass
class HttpRetryBudget:
    remaining_attempts: Optional[int] = None
    deadline: Optional[float] = None

    def can_retry(self, delay: float = 0) -> bool:
        return (self.remaining_attempts is None or self.remaining_attempts > 0) and (
            self.deadline is None or monotonic() + delay < self.deadline
        )

    def should_give_up(self, error: Exception) -> bool:
        delay = error.backoff + 1 if isinstance(error, UserDefinedBackoffException) else 0
        return not self.can_retry(delay)


class HttpClient:
    _DEFAULT_MAX_RETRY: int = 5
    _DEFAULT_MAX_TIME: int = 60 * 10
    # Backoff used in place of a rate-limit wait when another credential can serve the retry.
    # Kept non-zero so a misreporting authenticator degrades to a slow retry, not a hot loop
    # (the retry handler adds a second on top of whatever is returned).
    TOKEN_ROTATION_BACKOFF: float = 0.1
    _ACTIONS_TO_RETRY_ON = {
        ResponseAction.RETRY,
        ResponseAction.RATE_LIMITED,
        ResponseAction.REFRESH_TOKEN_THEN_RETRY,
    }

    def __init__(
        self,
        name: str,
        logger: logging.Logger,
        error_handler: Optional[ErrorHandler] = None,
        api_budget: Optional[APIBudget] = None,
        session: Optional[Union[requests.Session, requests_cache.CachedSession]] = None,
        authenticator: Optional[AuthBase] = None,
        use_cache: bool = False,
        backoff_strategy: Optional[Union[BackoffStrategy, List[BackoffStrategy]]] = None,
        error_message_parser: Optional[ErrorMessageParser] = None,
        disable_retries: bool = False,
        message_repository: Optional[MessageRepository] = None,
        request_timeout: Optional[Union[float, Tuple[Optional[float], Optional[float]]]] = None,
        use_tcp_keepalive: bool = False,
        deadline: Optional[float] = None,
        *,
        restrict_redirects_to_same_origin: bool = False,
    ):
        """
        `deadline` is a `time.monotonic()` timestamp. When set, no attempt starts after it, each
        attempt's timeout is capped at the time left, and retries stop waiting once it passes.
        """
        self._name = name
        self._deadline = deadline
        self._restrict_redirects_to_same_origin = restrict_redirects_to_same_origin
        self._session_manages_deadline = session is None
        self._api_budget: APIBudget = api_budget or APIBudget(policies=[])
        if session:
            self._session = session
        else:
            self._use_cache = use_cache
            self._session = self._request_session()
            if use_tcp_keepalive:
                tcp_keepalive_adapter = TcpKeepaliveHTTPAdapter(
                    pool_connections=MAX_CONNECTION_POOL_SIZE,
                    pool_maxsize=MAX_CONNECTION_POOL_SIZE,
                )
                self._session.mount("https://", tcp_keepalive_adapter)
                self._session.mount("http://", tcp_keepalive_adapter)
            else:
                self._session.mount(
                    "https://",
                    requests.adapters.HTTPAdapter(
                        pool_connections=MAX_CONNECTION_POOL_SIZE,
                        pool_maxsize=MAX_CONNECTION_POOL_SIZE,
                    ),
                )
        if isinstance(authenticator, AuthBase):
            self._session.auth = authenticator
        self._logger = logger
        self._error_handler = error_handler or HttpStatusErrorHandler(self._logger)
        if backoff_strategy is not None:
            if isinstance(backoff_strategy, list):
                self._backoff_strategies = backoff_strategy
            else:
                self._backoff_strategies = [backoff_strategy]
        else:
            self._backoff_strategies = [DefaultBackoffStrategy()]
        self._error_message_parser = error_message_parser or JsonErrorMessageParser()
        self._request_attempt_count: Dict[requests.PreparedRequest, int] = {}
        self._token_refresh_outcomes: Dict[requests.PreparedRequest, bool] = {}
        self._disable_retries = disable_retries
        self._message_repository = message_repository
        self._authenticator_update_failed = False
        self._request_timeout = request_timeout

    @property
    def cache_filename(self) -> str:
        """
        Override if needed. Return the name of cache file
        Note that if the environment variable REQUEST_CACHE_PATH is not set, the cache will be in-memory only.
        """
        return f"{self._name}.sqlite"

    def _request_session(self) -> requests.Session:
        """
        Session factory based on use_cache property and call rate limits (api_budget parameter)
        :return: instance of request-based session
        """
        if self._use_cache:
            cache_dir = os.getenv(ENV_REQUEST_CACHE_PATH)
            # Use in-memory cache if cache_dir is not set
            # This is a non-obvious interface, but it ensures we don't write sql files when running unit tests
            # Use in-memory cache if cache_dir is not set
            # This is a non-obvious interface, but it ensures we don't write sql files when running unit tests
            sqlite_path = (
                str(Path(cache_dir) / self.cache_filename)
                if cache_dir
                else "file::memory:?cache=shared"
            )
            # By using `PRAGMA synchronous=OFF` and `PRAGMA journal_mode=WAL`, we reduce the possible occurrences of `database table is locked` errors.
            # Note that those were blindly added at the same time and one or the other might be sufficient to prevent the issues but we have seen good results with both. Feel free to revisit given more information.
            # There are strong signals that `fast_save` might create problems but if the sync crashes, we start back from the beginning in terms of sqlite anyway so the impact should be minimal. Signals are:
            # * https://github.com/requests-cache/requests-cache/commit/7fa89ffda300331c37d8fad7f773348a3b5b0236#diff-f43db4a5edf931647c32dec28ea7557aae4cae8444af4b26c8ecbe88d8c925aaR238
            # * https://github.com/requests-cache/requests-cache/commit/7fa89ffda300331c37d8fad7f773348a3b5b0236#diff-2e7f95b7d7be270ff1a8118f817ea3e6663cdad273592e536a116c24e6d23c18R164-R168
            # * `If the application running SQLite crashes, the data will be safe, but the database [might become corrupted](https://www.sqlite.org/howtocorrupt.html#cfgerr) if the operating system crashes or the computer loses power before that data has been written to the disk surface.` in [this description](https://www.sqlite.org/pragma.html#pragma_synchronous).
            # The backend creates its tables when built, so build it under the lock too
            with _SQLITE_CACHE_LOCK:
                backend = requests_cache.SQLiteCache(sqlite_path, fast_save=True, wal=True)
                backend.responses._lock = backend.redirects._lock = _SQLITE_CACHE_LOCK
            return CachedLimiterSession(
                cache_name=sqlite_path,
                backend=backend,
                api_budget=self._api_budget,
                deadline=self._deadline,
                restrict_redirects_to_same_origin=self._restrict_redirects_to_same_origin,
                match_headers=True,
            )
        else:
            return LimiterSession(
                api_budget=self._api_budget,
                deadline=self._deadline,
                restrict_redirects_to_same_origin=self._restrict_redirects_to_same_origin,
            )

    def clear_cache(self) -> None:
        """
        Clear cached requests for current session, can be called any time
        """
        if isinstance(self._session, requests_cache.CachedSession):
            self._session.cache.clear()  # type: ignore # cache.clear is not typed

    def _dedupe_query_params(
        self, url: str, params: Optional[Mapping[str, str]]
    ) -> Mapping[str, str]:
        """
        Remove query parameters from params mapping if they are already encoded in the URL.
        :param url: URL with
        :param params:
        :return:
        """
        if params is None:
            params = {}
        query_string = urllib.parse.urlparse(url).query
        query_dict = {k: v[0] for k, v in urllib.parse.parse_qs(query_string).items()}

        duplicate_keys_with_same_value = {
            k for k in query_dict.keys() if str(params.get(k)) == str(query_dict[k])
        }
        return {k: v for k, v in params.items() if k not in duplicate_keys_with_same_value}

    def _create_prepared_request(
        self,
        http_method: str,
        url: str,
        dedupe_query_params: bool = False,
        headers: Optional[Mapping[str, str]] = None,
        params: Optional[Mapping[str, str]] = None,
        json: Optional[Mapping[str, Any]] = None,
        data: Optional[Union[str, Mapping[str, Any]]] = None,
    ) -> requests.PreparedRequest:
        if dedupe_query_params:
            query_params = self._dedupe_query_params(url, params)
        else:
            query_params = params or {}
        args = {"method": http_method, "url": url, "headers": headers, "params": query_params}
        if http_method.upper() in BODY_REQUEST_METHODS:
            if json and data:
                raise RequestBodyException(
                    "At the same time only one of the 'request_body_data' and 'request_body_json' functions can return data"
                )
            elif json:
                args["json"] = json
            elif data:
                args["data"] = data
        prepared_request: requests.PreparedRequest = self._session.prepare_request(
            requests.Request(**args)
        )

        return prepared_request

    @property
    def _max_retries(self) -> int:
        """
        Determines the max retries based on the provided error handler.
        """
        max_retries = None
        if self._disable_retries:
            max_retries = 0
        else:
            max_retries = self._error_handler.max_retries
        return max_retries if max_retries is not None else self._DEFAULT_MAX_RETRY

    @property
    def _max_time(self) -> int:
        """
        Determines the max time based on the provided error handler.
        """
        return (
            self._error_handler.max_time
            if self._error_handler.max_time is not None
            else self._DEFAULT_MAX_TIME
        )

    def _send_with_retry(
        self,
        request: requests.PreparedRequest,
        request_kwargs: Mapping[str, Any],
        log_formatter: Optional[Callable[[requests.Response], Any]] = None,
        exit_on_rate_limit: Optional[bool] = False,
        retry_budget: Optional[HttpRetryBudget] = None,
    ) -> requests.Response:
        """
        Sends a request with retry logic.

        Args:
            request (requests.PreparedRequest): The prepared HTTP request to send.
            request_kwargs (Mapping[str, Any]): Additional keyword arguments for the request.

        Returns:
            requests.Response: The HTTP response received from the server after retries.
        """

        max_retries = self._max_retries
        max_tries = max(0, max_retries) + 1
        max_time: float = self._max_time
        before_wait = self._check_retry_wait if self._deadline is not None else None
        retry_options: Dict[str, Any] = {}
        send = self._send
        if retry_budget is not None:
            if retry_budget.remaining_attempts is None:
                retry_budget.remaining_attempts = max_tries
                retry_budget.deadline = monotonic() + max_time
            if retry_budget.deadline is not None:
                max_time = max(0, retry_budget.deadline - monotonic())
            retry_options["giveup"] = retry_budget.should_give_up

            def send_with_budget(*args: Any, **kwargs: Any) -> requests.Response:
                assert retry_budget.remaining_attempts is not None
                retry_budget.remaining_attempts -= 1
                return self._send(*args, **kwargs)

            send = send_with_budget

        user_backoff_handler = user_defined_backoff_handler(
            max_tries=max_tries, max_time=max_time, before_wait=before_wait, **retry_options
        )(send)
        rate_limit_backoff_handler = rate_limit_default_backoff_handler(
            max_tries=max_tries,
            before_wait=before_wait,
            **retry_options,
            **({"max_time": max_time} if retry_budget is not None else {}),
        )
        backoff_handler = http_client_default_backoff_handler(
            max_tries=max_tries, max_time=max_time, before_wait=before_wait, **retry_options
        )
        # backoff handlers wrap _send, so it will always return a response -- except when all retries are exhausted
        try:
            response = backoff_handler(rate_limit_backoff_handler(user_backoff_handler))(
                request,
                request_kwargs,
                log_formatter=log_formatter,
                exit_on_rate_limit=exit_on_rate_limit,
            )  # type: ignore # mypy can't infer that backoff_handler wraps _send

            return response
        except BaseBackoffException as e:
            self._logger.error("Retries exhausted with backoff exception.", exc_info=True)

            is_rate_limited = (
                isinstance(e.response, requests.Response)
                and e.response.status_code == requests.codes.too_many_requests
            )

            if is_rate_limited:
                raise AirbyteTracedException(
                    internal_message=f"Rate limit retry budget exhausted. Last exception: {e}",
                    message="API rate limit exceeded.",
                    failure_type=FailureType.transient_error,
                    exception=e,
                    stream_descriptor=StreamDescriptor(name=self._name),
                )

            raise AirbyteTracedException(
                internal_message=f"Exhausted available request attempts. Exception: {e}",
                message=f"Exhausted available request attempts. Please see logs for more details. Exception: {e}",
                failure_type=e.failure_type or FailureType.system_error,
                exception=e,
                stream_descriptor=StreamDescriptor(name=self._name),
            )

    def _can_retry_on_another_token(self, request: requests.PreparedRequest) -> bool:
        """Whether the authenticator can serve this request from a different credential now.

        Opted into by implementing `TokenRotatingAuthenticator`.
        """
        authenticator = getattr(self._session, "auth", None)
        if not isinstance(authenticator, TokenRotatingAuthenticator):
            return False
        try:
            return bool(authenticator.has_alternative_token(request))
        except Exception:
            # Falling back to the computed wait is always safe, so never fail a retry over this.
            self._logger.debug(
                "Authenticator failed to report credential availability", exc_info=True
            )
            return False

    def _update_authenticator_from_response(
        self, request: requests.PreparedRequest, response: requests.Response
    ) -> None:
        """Let a quota-tracking authenticator reconcile its state against the server.

        Authenticators only ever see requests, so an authenticator that tracks per-token quota
        has no way to learn that the server disagrees with its local bookkeeping. This is the
        feedback channel, mirroring what `LimiterMixin.send` does for the API budget.

        Opted into by implementing `ResponseAwareAuthenticator`.
        """
        authenticator = getattr(self._session, "auth", None)
        if not isinstance(authenticator, ResponseAwareAuthenticator):
            return
        if getattr(response, "from_cache", False):
            # A replayed cached response carries the rate-limit headers from whenever it was
            # first fetched and consumed no quota of its own.
            return
        try:
            authenticator.update_from_response(request, response)
        except Exception:
            # Quota bookkeeping must never turn an otherwise fine response into a failure. Warn
            # once so a persistently broken update -- which silently degrades the connector back
            # to single-token behaviour -- is at least diagnosable from default-level logs.
            if not self._authenticator_update_failed:
                self._authenticator_update_failed = True
                self._logger.warning(
                    "Authenticator failed to update quota state from a response; token rotation "
                    "may fall back to local counters only. Further occurrences log at debug.",
                    exc_info=True,
                )
            else:
                self._logger.debug(
                    "Authenticator failed to update quota state from response", exc_info=True
                )

    def _check_retry_wait(self, seconds: float) -> None:
        assert self._deadline is not None
        if seconds >= remaining_time(self._deadline):
            raise deadline_exceeded()

    def _send(
        self,
        request: requests.PreparedRequest,
        request_kwargs: Mapping[str, Any],
        log_formatter: Optional[Callable[[requests.Response], Any]] = None,
        exit_on_rate_limit: Optional[bool] = False,
    ) -> requests.Response:
        if self._deadline is not None:
            remaining_time(self._deadline)
        if request not in self._request_attempt_count:
            self._request_attempt_count[request] = 1
        else:
            self._request_attempt_count[request] += 1
            if hasattr(self._session, "auth") and isinstance(self._session.auth, AuthBase):
                self._session.auth(request)

        self._logger.debug(
            "Making outbound API request",
            extra={
                "headers": mask_credential_headers(request.headers),
                "url": request.url,
                "request_body": request.body,
            },
        )

        response: Optional[requests.Response] = None
        exc: Optional[requests.RequestException] = None

        if self._request_timeout is not None and "timeout" not in request_kwargs:
            request_kwargs = {**request_kwargs, "timeout": self._request_timeout}
        if self._deadline is not None and not self._session_manages_deadline:
            request_kwargs = {
                **request_kwargs,
                "timeout": cap_request_timeout(self._deadline, request_kwargs.get("timeout")),
            }

        try:
            response = self._session.send(request, **request_kwargs)
        except requests.RequestException as e:
            exc = e

        if response is not None:
            self._update_authenticator_from_response(request, response)

        error_resolution: ErrorResolution = self._error_handler.interpret_response(
            response if response is not None else exc
        )

        # Evaluation of response.text can be heavy, for example, if streaming a large response
        # Do it only in debug mode
        if self._logger.isEnabledFor(logging.DEBUG) and response is not None:
            if request_kwargs.get("stream"):
                self._logger.debug(
                    "Receiving response, but not logging it as the response is streamed",
                    extra={"headers": response.headers, "status": response.status_code},
                )
            else:
                self._logger.debug(
                    "Receiving response",
                    extra={
                        "headers": response.headers,
                        "status": response.status_code,
                        "body": response.text,
                    },
                )

        # Request/response logging for declarative cdk
        if (
            log_formatter is not None
            and response is not None
            and self._message_repository is not None
        ):
            formatter = log_formatter
            # A response resolving to REDUCE_PAGE_SIZE or SPLIT_REQUEST_WINDOW is not a page of the stream:
            # the retriever discards it and re-issues the request with a smaller page size or a narrower
            # window. Logging it as an auxiliary request keeps it visible in the Connector Builder while
            # keeping it out of the per-slice page count, which would otherwise report "limit reached" on a
            # read that only retried.
            log_as_auxiliary = error_resolution.response_action in (
                ResponseAction.REDUCE_PAGE_SIZE,
                ResponseAction.SPLIT_REQUEST_WINDOW,
            )
            self._message_repository.log_message(
                Level.DEBUG,
                lambda: _as_auxiliary_request_log(
                    formatter(response),
                    title=(
                        f"Stream '{self._name}' page rejected, retrying with a smaller page size"
                        if error_resolution.response_action == ResponseAction.REDUCE_PAGE_SIZE
                        else f"Stream '{self._name}' request window rejected, retrying with a smaller window"
                    ),
                    description=(
                        (
                            f"Request for stream '{self._name}' whose response asked for a smaller page. The "
                            f"same page is requested again with a reduced page size, so this request produced "
                            f"no records."
                        )
                        if error_resolution.response_action == ResponseAction.REDUCE_PAGE_SIZE
                        else (
                            f"Request for stream '{self._name}' whose response asked for a smaller request "
                            f"window. The window is split and re-read as smaller children, so this request "
                            f"produced no records."
                        )
                    ),
                )
                if log_as_auxiliary
                else formatter(response),
            )

        self._handle_error_resolution(
            response=response,
            exc=exc,
            request=request,
            error_resolution=error_resolution,
            exit_on_rate_limit=exit_on_rate_limit,
        )

        return response  # type: ignore # will either return a valid response of type requests.Response or raise an exception

    def _get_response_body(self, response: requests.Response) -> Optional[JsonType]:
        """
        Extracts and returns the body of an HTTP response.

        This method attempts to parse the response body as JSON. If the response
        body is not valid JSON, it falls back to decoding the response content
        as a UTF-8 string. If both attempts fail, it returns None.

        Args:
            response (requests.Response): The HTTP response object.

        Returns:
            Optional[JsonType]: The parsed JSON object as a string, the decoded
            response content as a string, or None if both parsing attempts fail.
        """
        try:
            return str(response.json())
        except requests.exceptions.JSONDecodeError:
            try:
                return response.content.decode("utf-8")
            except Exception:
                return "The Content of the Response couldn't be decoded."

    def _evict_key(self, prepared_request: requests.PreparedRequest) -> None:
        """
        Addresses high memory consumption when enabling concurrency in https://github.com/airbytehq/oncall/issues/6821.

        The `_request_attempt_count` attribute keeps growing as multiple requests are made using the same `http_client`.
        To mitigate this issue, we evict keys for completed requests once we confirm that no further retries are needed.
        This helps manage memory usage more efficiently while maintaining the necessary logic for retry attempts.
        """
        if prepared_request in self._request_attempt_count:
            del self._request_attempt_count[prepared_request]
        self._token_refresh_outcomes.pop(prepared_request, None)

    def _auth_header_changed_since(self, request: requests.PreparedRequest) -> bool:
        """Whether the authenticator's current Authorization header differs from the one the request was sent with."""
        # request.headers is None on an unprepared request
        sent = request.headers.get("Authorization") if request.headers else None
        if not sent or not hasattr(self._session.auth, "get_auth_header"):
            return False
        current = self._session.auth.get_auth_header().get("Authorization")  # type: ignore[union-attr]
        return current is not None and current != sent

    @staticmethod
    def _is_token_endpoint_rejection(error: requests.exceptions.RequestException) -> bool:
        """Whether the token endpoint answered with a 4xx other than 429, i.e. it rejected the credentials rather than failing transiently."""
        response = error.response
        return (
            response is not None
            and 400 <= response.status_code < 500
            and response.status_code != 429
        )

    def _handle_error_resolution(
        self,
        response: Optional[requests.Response],
        exc: Optional[requests.RequestException],
        request: requests.PreparedRequest,
        error_resolution: ErrorResolution,
        exit_on_rate_limit: Optional[bool] = False,
    ) -> None:
        if error_resolution.response_action not in self._ACTIONS_TO_RETRY_ON:
            self._evict_key(request)

        if error_resolution.response_action == ResponseAction.RESET_PAGINATION:
            raise PaginationResetRequiredException()

        if error_resolution.response_action == ResponseAction.RESET_SYNC_TOKEN:
            raise SyncTokenResetRequiredException(error_resolution.error_message)

        if error_resolution.response_action == ResponseAction.REDUCE_PAGE_SIZE:
            raise PageSizeReductionRequiredException(
                stream_name=self._name, error_message=error_resolution.error_message
            )

        if error_resolution.response_action == ResponseAction.SPLIT_REQUEST_WINDOW:
            raise RequestWindowSplitRequiredException(
                stream_name=self._name,
                error_message=error_resolution.error_message,
                failure_type=error_resolution.failure_type,
            )

        # Emit stream status RUNNING with the reason RATE_LIMITED to log that the rate limit has been reached
        if error_resolution.response_action == ResponseAction.RATE_LIMITED:
            # TODO: Update to handle with message repository when concurrent message repository is ready
            reasons = [AirbyteStreamStatusReason(type=AirbyteStreamStatusReasonType.RATE_LIMITED)]
            message = orjson.dumps(
                AirbyteMessageSerializer.dump(
                    stream_status_as_airbyte_message(
                        StreamDescriptor(name=self._name), AirbyteStreamStatus.RUNNING, reasons
                    )
                )
            ).decode()

            # Simply printing the stream status is a temporary solution and can cause future issues. Currently, the _send method is
            # wrapped with backoff decorators, and we can only emit messages by iterating record_iterator in the abstract source at the
            # end of the retry decorator behavior. This approach does not allow us to emit messages in the queue before exiting the
            # backoff retry loop. Adding `\n` to the message and ignore 'end' ensure that few messages are printed at the same time.
            print(f"{message}\n", end="", flush=True)

        # Handle REFRESH_TOKEN_THEN_RETRY: force refresh the OAuth token before retrying,
        # at most once per request. A config error from the refresh (e.g. bad credentials,
        # including a 4xx rejection from the token endpoint) or a request rejected again
        # after a refresh attempt fails fast instead of refreshing in a loop; the failure
        # type reflects whether the refresh succeeded. Transient refresh failures (network
        # errors, 5xx, 429) keep the retry transient. Non-OAuth auth types (e.g.,
        # BearerAuthenticator) fall through to normal retry.
        if error_resolution.response_action == ResponseAction.REFRESH_TOKEN_THEN_RETRY:
            status = (
                f"status code '{response.status_code}'"
                if response is not None
                else f"exception '{exc}'"
            )
            if request in self._token_refresh_outcomes:
                refreshed = self._token_refresh_outcomes[request]
                self._evict_key(request)
                if refreshed:
                    internal_message = f"'{request.method}' request to '{request.url}' was rejected with {status} again after the OAuth token was refreshed; not refreshing again."
                    failure_type = FailureType.config_error
                    message = "Refreshed OAuth access token is rejected by the API."
                else:
                    internal_message = f"'{request.method}' request to '{request.url}' was rejected with {status} and the OAuth token could not be refreshed; not refreshing again."
                    failure_type = FailureType.transient_error
                    message = (
                        "API rejects the current OAuth access token and the token refresh failed."
                    )
                if error_resolution.error_message:
                    internal_message += (
                        f" Error handler message: '{error_resolution.error_message}'"
                    )
                self._logger.error(internal_message)
                raise AirbyteTracedException(
                    internal_message=internal_message,
                    message=message,
                    failure_type=failure_type,
                )
            if (
                hasattr(self._session, "auth")
                and self._session.auth is not None
                and hasattr(self._session.auth, "refresh_and_set_access_token")
            ):
                self._token_refresh_outcomes[request] = False
                try:
                    if self._auth_header_changed_since(request):
                        self._logger.info(
                            "OAuth token was already replaced since this request was sent; retrying with the current token without refreshing again."
                        )
                    else:
                        self._session.auth.refresh_and_set_access_token()  # type: ignore[union-attr]
                        self._logger.info(
                            "Refreshed OAuth token due to REFRESH_TOKEN_THEN_RETRY response action"
                        )
                    self._token_refresh_outcomes[request] = True
                except AirbyteTracedException as refresh_error:
                    if refresh_error.failure_type == FailureType.config_error:
                        self._evict_key(request)
                        raise
                    self._logger.warning(
                        f"Failed to refresh OAuth token: {refresh_error}. Proceeding with retry using existing token."
                    )
                except requests.exceptions.RequestException as refresh_error:
                    if self._is_token_endpoint_rejection(refresh_error):
                        self._evict_key(request)
                        internal_message = (
                            f"'{request.method}' request to '{request.url}' was rejected with {status} and the OAuth token endpoint "
                            f"rejected the refresh request: {refresh_error}"
                        )
                        self._logger.error(internal_message)
                        raise AirbyteTracedException(
                            internal_message=internal_message,
                            message="OAuth token refresh request is rejected by the token endpoint.",
                            failure_type=FailureType.config_error,
                        ) from refresh_error
                    self._logger.warning(
                        f"Failed to refresh OAuth token: {refresh_error}. Proceeding with retry using existing token."
                    )
                except Exception as refresh_error:
                    self._logger.warning(
                        f"Failed to refresh OAuth token: {refresh_error}. Proceeding with retry using existing token."
                    )
            else:
                self._logger.warning(
                    "REFRESH_TOKEN_THEN_RETRY action received but authenticator does not support token refresh. "
                    "Proceeding with normal retry."
                )

        if error_resolution.response_action == ResponseAction.FAIL:
            if response is not None:
                filtered_response_message = filter_secrets(
                    f"Request (body): '{str(request.body)}'. Response (body): '{self._get_response_body(response)}'. Response (headers): '{response.headers}'."
                )
                error_message = f"'{request.method}' request to '{request.url}' failed with status code '{response.status_code}' and error message: '{self._error_message_parser.parse_response_error_message(response)}'. {filtered_response_message}"
            else:
                error_message = (
                    f"'{request.method}' request to '{request.url}' failed with exception: '{exc}'"
                )

            # ensure the exception message is emitted before raised
            self._logger.error(error_message)

            raise AirbyteTracedException(
                internal_message=error_message,
                message=error_resolution.error_message or error_message,
                failure_type=error_resolution.failure_type,
            )

        elif error_resolution.response_action == ResponseAction.IGNORE:
            if response is not None:
                log_message = f"Ignoring response for '{request.method}' request to '{request.url}' with response code '{response.status_code}'"
            else:
                log_message = f"Ignoring response for '{request.method}' request to '{request.url}' with error '{exc}'"

            self._logger.info(error_resolution.error_message or log_message)

        # TODO: Consider dynamic retry count depending on subsequent error codes
        elif error_resolution.response_action in (
            ResponseAction.RETRY,
            ResponseAction.RATE_LIMITED,
            ResponseAction.REFRESH_TOKEN_THEN_RETRY,
        ):
            user_defined_backoff_time = None
            # Asked before the strategies, not after. The backoff they compute describes the
            # credential the server just rejected, so when another credential can serve the
            # retry that wait is irrelevant -- and a strategy is allowed to refuse a wait by
            # raising (`max_waiting_time_in_seconds`), which would otherwise end the stream
            # before rotation was ever considered. Rotating is strictly the better outcome
            # there: it is the same retry, seconds from now, on a credential with quota.
            #
            # Two consequences of not calling the strategies, both deliberate. A rate limit
            # that yields no backoff at all now rotates too, rather than falling through to
            # the default exponential retry -- on a rotating credential that is the better
            # behaviour, and `has_alternative_token` only answers True when the retry will
            # rotate -- the CDK's own authenticator narrows that further, to a sending credential
            # that is tracked and spent. And a `max_waiting_time_in_seconds` the manifest got
            # wrong -- one that cannot be evaluated -- is not reported from here, since that
            # error is raised from inside the strategy. Both capped strategies therefore resolve
            # the field once in `__post_init__` too, so a manifest mistake fails at startup
            # rather than waiting for a rate limit that finds no spare credential.
            rotate_instead_of_waiting = (
                error_resolution.response_action == ResponseAction.RATE_LIMITED
                and self._can_retry_on_another_token(request)
            )

            if rotate_instead_of_waiting:
                # Says that a wait was skipped without the number, which is no longer computed,
                # and names the cap explicitly: a connector that configured one gets no other
                # signal that the retry went ahead without consulting it.
                self._logger.info(
                    "Rate limited on the current credential; retrying in "
                    f"{self.TOKEN_ROTATION_BACKOFF}s with another one instead of waiting for the "
                    "rate limit to reset. Any configured backoff, including a wait cap, is not "
                    "evaluated for this retry."
                )
                user_defined_backoff_time = self.TOKEN_ROTATION_BACKOFF
            else:
                for backoff_strategy in self._backoff_strategies:
                    backoff_time = backoff_strategy.backoff_time(
                        response_or_exception=response if response is not None else exc,
                        attempt_count=self._request_attempt_count[request],
                    )
                    if backoff_time:
                        user_defined_backoff_time = backoff_time
                        break

            error_message = (
                error_resolution.error_message
                or f"Request to {request.url} failed with failure type {error_resolution.failure_type}, response action {error_resolution.response_action}."
            )

            retry_endlessly = (
                error_resolution.response_action == ResponseAction.RATE_LIMITED
                and not exit_on_rate_limit
            )

            if user_defined_backoff_time:
                raise UserDefinedBackoffException(
                    backoff=user_defined_backoff_time,
                    request=request,
                    response=(response if response is not None else exc),
                    error_message=error_message,
                    failure_type=error_resolution.failure_type,
                )

            elif retry_endlessly:
                raise RateLimitBackoffException(
                    request=request,
                    response=(response if response is not None else exc),
                    error_message=error_message,
                    failure_type=error_resolution.failure_type,
                )

            raise DefaultBackoffException(
                request=request,
                response=(response if response is not None else exc),
                error_message=error_message,
                failure_type=error_resolution.failure_type,
            )

        elif response:
            try:
                response.raise_for_status()
            except requests.HTTPError as e:
                self._logger.error(response.text)
                raise e

    @property
    def name(self) -> str:
        return self._name

    def send_request(
        self,
        http_method: str,
        url: str,
        request_kwargs: Mapping[str, Any],
        headers: Optional[Mapping[str, str]] = None,
        params: Optional[Mapping[str, str]] = None,
        json: Optional[Mapping[str, Any]] = None,
        data: Optional[Union[str, Mapping[str, Any]]] = None,
        dedupe_query_params: bool = False,
        log_formatter: Optional[Callable[[requests.Response], Any]] = None,
        exit_on_rate_limit: Optional[bool] = False,
        *,
        bypass_cache: bool = False,
        retry_budget: Optional[HttpRetryBudget] = None,
    ) -> Tuple[requests.PreparedRequest, requests.Response]:
        """
        Prepares and sends request and return request and response objects.
        """

        request: requests.PreparedRequest = self._create_prepared_request(
            http_method=http_method,
            url=url,
            dedupe_query_params=dedupe_query_params,
            headers=headers,
            params=params,
            json=json,
            data=data,
        )

        if bypass_cache and isinstance(self._session, requests_cache.CacheMixin):
            cache_control = request.headers.get("Cache-Control")
            request.headers["Cache-Control"] = (
                f"{cache_control}, no-store" if cache_control else "no-store"
            )

        env_settings = self._session.merge_environment_settings(
            url=request.url,
            proxies=request_kwargs.get("proxies", {}),
            stream=request_kwargs.get("stream"),
            verify=request_kwargs.get("verify"),
            cert=request_kwargs.get("cert"),
        )
        request_kwargs = {**request_kwargs, **env_settings}

        response: requests.Response = self._send_with_retry(
            request=request,
            request_kwargs=request_kwargs,
            log_formatter=log_formatter,
            exit_on_rate_limit=exit_on_rate_limit,
            retry_budget=retry_budget,
        )

        return request, response
