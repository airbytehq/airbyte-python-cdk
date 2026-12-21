import ipaddress
import logging
import socket
from unittest.mock import Mock

import pytest
import requests_mock
from requests import PreparedRequest, Response, Session
from requests.exceptions import InvalidURL, ProxyError
from urllib3.util import connection

from airbyte_cdk.logger import AirbyteLogFormatter
from airbyte_cdk.utils.airbyte_secrets_utils import update_secrets
from airbyte_cdk.utils.outbound_request_filter import (
    BlockedDestination,
    DestinationClass,
    OutboundProxyNotAllowedError,
    OutboundRequestPolicy,
    _normalize_hostname,
    _reset_request_filter_policy_for_testing,
    _resolve_cname_chain,
    _validate_prepared_request,
    cloud_outbound_request_policy,
    init_internal_request_filter,
    log_refused_outbound_request,
)
from airbyte_cdk.utils.traced_exception import AirbyteTracedException

_ORIGINAL_SESSION_SEND = Session.send
_ORIGINAL_CREATE_CONNECTION = connection.create_connection


@pytest.fixture(autouse=True)
def reset_process_filter(monkeypatch):
    monkeypatch.setattr(Session, "send", _ORIGINAL_SESSION_SEND)
    monkeypatch.setattr(connection, "create_connection", _ORIGINAL_CREATE_CONNECTION)
    _reset_request_filter_policy_for_testing()
    yield
    monkeypatch.setattr(Session, "send", _ORIGINAL_SESSION_SEND)
    _reset_request_filter_policy_for_testing()


def _request(url: str) -> PreparedRequest:
    request = PreparedRequest()
    request.method = "GET"
    request.headers = {}
    request.url = url
    return request


def _address_info(*addresses: str, canonical_name: str = ""):
    return [
        (
            socket.AF_INET6 if ":" in address else socket.AF_INET,
            socket.SOCK_STREAM,
            socket.IPPROTO_TCP,
            canonical_name if index == 0 else "",
            (address, 443, 0, 0) if ":" in address else (address, 443),
        )
        for index, address in enumerate(addresses)
    ]


@pytest.mark.parametrize(
    "authority,address,expected",
    [
        (
            "cloud.airbyte.com",
            None,
            BlockedDestination(
                "hostname", "protected_service", "https", 443, matched_rule="cloud.airbyte.com"
            ),
        ),
        (
            "denied.example",
            None,
            BlockedDestination(
                "hostname", "other_policy", "https", 443, matched_rule="denied.example"
            ),
        ),
        (
            "denied.example:invalid",
            None,
            BlockedDestination(
                "hostname", "other_policy", "https", None, matched_rule="denied.example"
            ),
        ),
        (
            "target.example",
            "fe80::1",
            BlockedDestination(
                "address", "metadata_or_link_local", "https", 443, blocked_address="fe80::1"
            ),
        ),
        (
            "target.example:8443",
            "192.0.2.1",
            BlockedDestination(
                "address", "private_or_non_global", "https", 8443, blocked_address="192.0.2.1"
            ),
        ),
        (
            "target.example",
            "8.8.8.8",
            BlockedDestination(
                "address", "restricted_network", "https", 443, blocked_address="8.8.8.8"
            ),
        ),
    ],
)
def test_deny_observer_receives_blocked_destination_before_send(
    mocker, authority: str, address: str | None, expected: BlockedDestination
) -> None:
    send = mocker.patch.object(Session, "send", autospec=True)
    resolver = mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info(address) if address else [],
    )
    observer = Mock()

    init_internal_request_filter(
        OutboundRequestPolicy(
            blocked_hosts=frozenset({"cloud.airbyte.com", "denied.example"}),
            blocked_networks=(ipaddress.ip_network("8.8.8.0/24"),),
        ),
        deny_observer=observer,
    )

    with pytest.raises(AirbyteTracedException):
        Session().send(_request(f"HTTPS://{authority}/private-synthetic-path"))

    observer.assert_called_once_with(expected)
    send.assert_not_called()
    assert resolver.call_count == int(address is not None)


@pytest.mark.parametrize("observer_fails", [True, False])
def test_observer_failure_or_absence_preserves_deny(mocker, observer_fails) -> None:
    send = mocker.patch.object(Session, "send", autospec=True)
    observer = Mock(side_effect=RuntimeError) if observer_fails else None
    init_internal_request_filter(
        OutboundRequestPolicy(blocked_hosts=frozenset({"denied.example"})),
        deny_observer=observer,
    )

    with pytest.raises(AirbyteTracedException, match="Invalid URL endpoint"):
        Session().send(_request("https://denied.example/"))

    if observer is not None:
        observer.assert_called_once_with(
            BlockedDestination(
                "hostname", "other_policy", "https", 443, matched_rule="denied.example"
            )
        )
    send.assert_not_called()


def test_dns_failure_does_not_notify_policy_observer(mocker) -> None:
    resolver = mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        side_effect=socket.gaierror,
    )
    observer = Mock()
    init_internal_request_filter(deny_observer=observer)

    with pytest.raises(InvalidURL):
        Session().send(_request("https://target.example/"))

    resolver.assert_called_once()
    observer.assert_not_called()


@pytest.mark.parametrize(
    "address",
    [
        "10.0.0.1",
        "100.64.0.1",
        "127.0.0.1",
        "169.254.169.254",
        "192.0.2.1",
        "224.0.0.1",
        "::1",
        "::ffff:127.0.0.1",
        "fe80::1",
        "ff02::1",
    ],
)
def test_non_global_addresses_are_rejected(mocker, address):
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info(address),
    )

    with pytest.raises(AirbyteTracedException) as exc_info:
        _validate_prepared_request(_request("https://target.example/"))
    assert exc_info.value.internal_message
    # Compare against Python's own spelling: older versions print "::ffff:127.0.0.1" as "::ffff:7f00:1".
    assert str(ipaddress.ip_address(address)) in exc_info.value.internal_message


def test_any_denied_address_rejects_a_mixed_ipv4_ipv6_response(mocker):
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("8.8.8.8", "fd00::1"),
    )

    with pytest.raises(AirbyteTracedException) as exc_info:
        _validate_prepared_request(_request("https://target.example/"))
    assert exc_info.value.internal_message
    assert "fd00::1" in exc_info.value.internal_message


def test_unrelated_global_address_is_allowed(mocker):
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("8.8.8.8", "2001:4860:4860::8888"),
    )

    _validate_prepared_request(_request("https://target.example/"))


@pytest.mark.parametrize(
    "hostname",
    [
        "MCP.AIRBYTE.COM.",
        "cloud.airbyte.com",
        "cloud.airbyte.com.",
        "CONNECTORS.AIRBYTE.COM",
    ],
)
def test_manifest_server_policy_rejects_normalized_airbyte_hostnames(hostname):
    policy = cloud_outbound_request_policy(include_airbyte_service_names=True)
    init_internal_request_filter(policy)

    with pytest.raises(AirbyteTracedException) as exc_info:
        Session().send(_request(f"https://{hostname}/"))
    assert exc_info.value.internal_message
    assert "hostname" in exc_info.value.internal_message


@pytest.mark.parametrize(
    "url,cnames,canonical_name",
    [
        ("https://api.airbyte.com/v1/workspaces", ("cloud.airbyte.io",), "CLOUD.AIRBYTE.IO."),
        ("https://cloud.airbyte.io/", (), ""),
    ],
)
def test_manifest_server_policy_allows_public_airbyte_frontend(
    mocker, url: str, cnames: tuple[str, ...], canonical_name: str
) -> None:
    underlying_send = mocker.patch.object(Session, "send", autospec=True, return_value=Response())
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter._resolve_cname_chain",
        return_value=iter(cnames),
    )
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("8.8.8.8", canonical_name=canonical_name),
    )
    init_internal_request_filter(cloud_outbound_request_policy(include_airbyte_service_names=True))

    response = Session().send(_request(url))

    assert response is underlying_send.return_value
    underlying_send.assert_called_once()


@pytest.mark.parametrize(
    "cname,canonical_name,address,kind,denied_destination",
    [
        ("mcp.airbyte.com", "", "8.8.8.8", "hostname", "mcp.airbyte.com"),
        (
            "cloud.airbyte.io",
            "connectors.airbyte.com",
            "8.8.8.8",
            "hostname",
            "connectors.airbyte.com",
        ),
        ("cloud.airbyte.com", "", "8.8.8.8", "hostname", "cloud.airbyte.com"),
        ("cloud.airbyte.io", "cloud.airbyte.io", "10.0.0.1", "address", "10.0.0.1"),
        ("cloud.airbyte.io", "cloud.airbyte.io", "8.8.8.8", "address", "8.8.8.8"),
    ],
)
def test_public_airbyte_api_still_checks_resolved_destinations(
    mocker,
    monkeypatch,
    cname: str,
    canonical_name: str,
    address: str,
    kind: str,
    denied_destination: str,
) -> None:
    monkeypatch.setenv("AIRBYTE_SSRF_DENY_CIDRS", "8.8.8.8/32")
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter._resolve_cname_chain",
        return_value=iter([cname]),
    )
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info(address, canonical_name=canonical_name),
    )
    init_internal_request_filter(cloud_outbound_request_policy(include_airbyte_service_names=True))

    with pytest.raises(AirbyteTracedException) as exc_info:
        Session().send(_request("https://api.airbyte.com/v1/workspaces"))

    assert (
        exc_info.value.internal_message
        == f"Invalid URL endpoint: {kind} {denied_destination!r} is not permitted"
    )


def test_manifest_server_can_explicitly_deny_public_airbyte_api(mocker, monkeypatch) -> None:
    monkeypatch.setenv("AIRBYTE_SSRF_DENY_HOSTS", "api.airbyte.com")
    resolve_cnames = mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter._resolve_cname_chain",
    )
    init_internal_request_filter(cloud_outbound_request_policy(include_airbyte_service_names=True))

    with pytest.raises(AirbyteTracedException) as exc_info:
        Session().send(_request("https://api.airbyte.com/v1/workspaces"))

    assert (
        exc_info.value.internal_message
        == "Invalid URL endpoint: hostname 'api.airbyte.com' is not permitted"
    )
    resolve_cnames.assert_not_called()


@pytest.mark.parametrize(
    "hostname",
    [
        "1u.ms",
        "probe.1u.ms",
        "nip.io",
        "169.254.169.254.nip.io",
        "sslip.io",
        "169-254-169-254.sslip.io",
    ],
)
def test_manifest_server_policy_rejects_common_rebinding_services(hostname):
    policy = cloud_outbound_request_policy(include_airbyte_service_names=True)
    init_internal_request_filter(policy)

    with pytest.raises(AirbyteTracedException) as exc_info:
        Session().send(_request(f"https://{hostname}/"))

    assert exc_info.value.internal_message
    assert "hostname" in exc_info.value.internal_message


@pytest.mark.parametrize(
    "hostname",
    [
        "1u.ms.attacker.example",
        "notnip.io",
        "sslip.io.example",
    ],
)
def test_manifest_server_rebinding_suffixes_use_dns_label_boundaries(mocker, hostname):
    underlying_send = mocker.patch.object(Session, "send", return_value=Response())
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("8.8.8.8"),
    )
    policy = cloud_outbound_request_policy(include_airbyte_service_names=True)
    init_internal_request_filter(policy)

    response = Session().send(_request(f"https://{hostname}/"))

    assert isinstance(response, Response)
    underlying_send.assert_called_once()


def test_rebinding_service_defaults_are_limited_to_manifest_server_policy(mocker):
    underlying_send = mocker.patch.object(Session, "send", return_value=Response())
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("8.8.8.8"),
    )
    init_internal_request_filter(cloud_outbound_request_policy())

    response = Session().send(_request("https://probe.1u.ms/"))

    assert isinstance(response, Response)
    underlying_send.assert_called_once()


def test_configured_suffix_matching_uses_dns_label_boundaries(mocker, monkeypatch):
    underlying_send = mocker.patch.object(Session, "send", return_value=Response())
    monkeypatch.setenv("AIRBYTE_SSRF_DENY_HOST_SUFFIXES", "service.example")
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("8.8.8.8"),
    )
    policy = cloud_outbound_request_policy()
    init_internal_request_filter(policy)

    response = Session().send(_request("https://service.example.attacker.example/"))

    assert isinstance(response, Response)
    underlying_send.assert_called_once()


@pytest.mark.parametrize("hostname", ["service.example", "api.service.example."])
def test_configured_suffix_rejects_apex_and_subdomains(monkeypatch, hostname):
    monkeypatch.setenv("AIRBYTE_SSRF_DENY_HOST_SUFFIXES", "service.example")
    init_internal_request_filter(cloud_outbound_request_policy())

    with pytest.raises(AirbyteTracedException) as exc_info:
        Session().send(_request(f"https://{hostname}/"))

    assert exc_info.value.internal_message
    assert "hostname" in exc_info.value.internal_message


def test_idna_hostnames_are_normalized_for_policy_matching(monkeypatch):
    monkeypatch.setenv("AIRBYTE_SSRF_DENY_HOSTS", "bücher.example")
    monkeypatch.setenv("AIRBYTE_SSRF_DENY_HOST_SUFFIXES", ".internal.example")
    policy = cloud_outbound_request_policy()
    assert "xn--bcher-kva.example" in policy.blocked_hosts
    assert "internal.example" in policy.blocked_suffixes
    assert _normalize_hostname("BÜCHER.EXAMPLE.") == "xn--bcher-kva.example"


@pytest.mark.parametrize(
    ("cidr", "address"),
    [
        ("35.1.2.3/32", "35.1.2.3"),
        ("2001:4860:4860::8888/128", "2001:4860:4860::8888"),
    ],
)
def test_configured_public_cidr_is_rejected(mocker, monkeypatch, cidr, address):
    monkeypatch.setenv("AIRBYTE_SSRF_DENY_CIDRS", cidr)
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info(address),
    )
    init_internal_request_filter(cloud_outbound_request_policy())

    with pytest.raises(AirbyteTracedException) as exc_info:
        Session().send(_request("https://public-lb.example/"))
    assert exc_info.value.internal_message
    assert address in exc_info.value.internal_message


def test_mapped_public_ipv6_is_checked_against_ipv4_deny_network(mocker, monkeypatch):
    monkeypatch.setenv("AIRBYTE_SSRF_DENY_CIDRS", "35.1.2.3/32")
    underlying_send = mocker.patch("requests.adapters.HTTPAdapter.send", return_value=Response())
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("::ffff:35.1.2.3"),
    )
    init_internal_request_filter(cloud_outbound_request_policy())

    with pytest.raises(AirbyteTracedException):
        Session().send(_request("https://[::ffff:35.1.2.3]/"))

    underlying_send.assert_not_called()


def test_unrelated_mapped_public_ipv6_remains_allowed(mocker, monkeypatch):
    monkeypatch.setenv("AIRBYTE_SSRF_DENY_CIDRS", "35.1.2.3/32")
    underlying_send = mocker.patch("requests.adapters.HTTPAdapter.send", return_value=Response())
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("::ffff:35.1.2.4"),
    )
    init_internal_request_filter(cloud_outbound_request_policy())

    response = Session().send(_request("https://[::ffff:35.1.2.4]/"))

    assert isinstance(response, Response)
    underlying_send.assert_called_once()


def test_invalid_configured_cidr_fails_policy_construction(monkeypatch):
    monkeypatch.setenv("AIRBYTE_SSRF_DENY_CIDRS", "not-a-network")

    with pytest.raises(ValueError, match="not-a-network"):
        cloud_outbound_request_policy()


@pytest.mark.parametrize(
    "target,expected_class,expected_rule",
    [
        ("mcp.airbyte.com", "protected_service", "mcp.airbyte.com"),
        ("synthetic-alias.svc.cluster.local", "other_policy", "svc.cluster.local"),
    ],
)
def test_cname_target_is_checked_before_address_resolution(
    mocker, target: str, expected_class: DestinationClass, expected_rule: str
) -> None:
    policy = cloud_outbound_request_policy(include_airbyte_service_names=True).merge(
        OutboundRequestPolicy(blocked_suffixes=frozenset({"cluster.local", "svc.cluster.local"}))
    )
    observer = Mock()
    init_internal_request_filter(policy, deny_observer=observer)
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter._resolve_cname_chain",
        return_value=iter([target]),
    )
    address_lookup = mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("8.8.8.8"),
    )

    with pytest.raises(AirbyteTracedException) as exc_info:
        Session().send(_request("https://attacker-controlled.example/"))
    assert exc_info.value.internal_message
    assert target in exc_info.value.internal_message
    address_lookup.assert_not_called()
    observer.assert_called_once_with(
        BlockedDestination("hostname", expected_class, "https", 443, matched_rule=expected_rule)
    )


def test_getaddrinfo_canonical_name_is_checked(mocker):
    policy = OutboundRequestPolicy(blocked_hosts=frozenset({"blocked.example"}))
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("8.8.8.8", canonical_name="blocked.example."),
    )
    _reset_request_filter_policy_for_testing()
    init_internal_request_filter(policy)

    with pytest.raises(AirbyteTracedException) as exc_info:
        Session().send(_request("https://alias.example/"))
    assert exc_info.value.internal_message
    assert "blocked.example" in exc_info.value.internal_message


def test_cname_loop_is_rejected(mocker):
    first = Mock()
    first.target.to_text.return_value = "second.example."
    second = Mock()
    second.target.to_text.return_value = "first.example."
    resolver = Mock()
    resolver.resolve.side_effect = [[first], [second]]
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter._get_cname_resolver",
        return_value=resolver,
    )

    with pytest.raises(socket.gaierror, match="loop"):
        list(_resolve_cname_chain("first.example"))


@pytest.mark.parametrize(
    "start,destination_host,cnames",
    [
        ("https://allowed.example/start", "mcp.airbyte.com", ()),
        (
            "https://api.airbyte.com/v1/workspaces",
            "cloud.airbyte.com",
            ("cloud.airbyte.io",),
        ),
        (
            "https://api.airbyte.com/v1/workspaces",
            "connectors.airbyte.com",
            ("cloud.airbyte.io",),
        ),
    ],
)
def test_redirect_destination_is_revalidated(
    mocker, start: str, destination_host: str, cnames: tuple[str, ...]
) -> None:
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter.socket.getaddrinfo",
        return_value=_address_info("8.8.8.8"),
    )
    mocker.patch(
        "airbyte_cdk.utils.outbound_request_filter._resolve_cname_chain",
        return_value=iter(cnames),
    )
    init_internal_request_filter(cloud_outbound_request_policy(include_airbyte_service_names=True))

    destination = f"https://{destination_host}/secret"
    adapter = requests_mock.Adapter()
    adapter.register_uri(
        "GET",
        start,
        status_code=302,
        headers={"Location": destination},
    )
    adapter.register_uri("GET", destination, text="should not be reached")
    session = Session()
    session.mount("https://", adapter)

    with pytest.raises(AirbyteTracedException) as exc_info:
        session.get(start)

    assert (
        exc_info.value.internal_message
        == f"Invalid URL endpoint: hostname {destination_host!r} is not permitted"
    )
    assert [request.url for request in adapter.request_history] == [start]


@pytest.mark.parametrize("trailing_dot", ["", "."])
def test_https_connection_uses_validated_addresses_and_original_tls_hostname(mocker, trailing_dot):
    hostname = "target.example"
    dns_hostname = hostname + trailing_dot
    ipv6 = "2001:4860:4860::8888"
    ipv4 = "8.8.8.8"
    resolver = mocker.patch.object(socket, "getaddrinfo", return_value=_address_info(ipv6, ipv4))

    def dial_address(address, *args, **kwargs):
        if address[0] == ipv6:
            raise OSError("unreachable")
        return Mock()

    dial = mocker.patch.object(connection, "create_connection", side_effect=dial_address)
    tls = mocker.patch(
        "urllib3.connection._ssl_wrap_socket_and_match_hostname",
        side_effect=RuntimeError("Reached TLS setup"),
    )
    init_internal_request_filter()

    with Session() as session, pytest.raises(RuntimeError, match="Reached TLS setup"):
        session.trust_env = False
        session.get(f"https://{dns_hostname}:8443/")

    resolver.assert_called_once_with(dns_hostname, 8443, flags=socket.AI_CANONNAME)
    assert [call.args[0] for call in dial.call_args_list] == [(ipv6, 8443), (ipv4, 8443)]
    tls.assert_called_once()
    assert tls.call_args.kwargs["server_hostname"] == hostname
    assert tls.call_args.kwargs["cert_reqs"] == "CERT_REQUIRED"


def test_proxy_routes_are_rejected_before_connecting(mocker):
    mocker.patch.object(socket, "getaddrinfo", return_value=_address_info("8.8.8.8"))
    dial = mocker.patch.object(connection, "create_connection")
    init_internal_request_filter()

    assert issubclass(OutboundProxyNotAllowedError, ProxyError)
    with Session() as session, pytest.raises(OutboundProxyNotAllowedError):
        session.trust_env = False
        session.get("https://target.example/", proxies={"https": "https://proxy.example:8443"})

    dial.assert_not_called()


def test_filter_installation_is_idempotent(mocker):
    underlying_send = mocker.patch.object(Session, "send", return_value=Response())
    init_internal_request_filter()
    init_internal_request_filter()

    Session().send(_request("https://8.8.8.8/"))

    underlying_send.assert_called_once()


def test_log_refused_outbound_request_formats_address_and_rule_and_masks_secrets(
    caplog: pytest.LogCaptureFixture,
) -> None:
    update_secrets(["secret-host.example"])
    try:
        with caplog.at_level(logging.WARNING, logger="airbyte"):
            log_refused_outbound_request(
                BlockedDestination(
                    kind="address",
                    destination_class="metadata_or_link_local",
                    scheme="https",
                    port=443,
                    blocked_address="169.254.169.254",
                )
            )
            log_refused_outbound_request(
                BlockedDestination(
                    kind="hostname",
                    destination_class="other_policy",
                    scheme="https",
                    port=None,
                    matched_rule="secret-host.example",
                )
            )
    finally:
        update_secrets([])

    warning_records = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert [r.getMessage() for r in warning_records] == [
        "Outbound request refused: address metadata_or_link_local, scheme https, port 443, address 169.254.169.254",
        "Outbound request refused: hostname other_policy, scheme https, port unknown, rule secret-host.example",
    ]
    formatter = AirbyteLogFormatter("%(message)s")
    update_secrets(["secret-host.example"])
    try:
        formatted = formatter.format(warning_records[1])
    finally:
        update_secrets([])
    assert "secret-host.example" not in formatted
    assert "rule ****" in formatted
