"""Exercise the real urllib3 connection boundary without any network I/O."""
import io
import socket
from unittest import mock

import pytest
import requests
from requests.adapters import HTTPAdapter
from urllib3.connection import HTTPSConnection
from urllib3.connectionpool import HTTPSConnectionPool
from urllib3.exceptions import ConnectTimeoutError, NameResolutionError, NewConnectionError

from tap_workday_raas.url_routing import PublicHttpsSession, _PublicHTTPSConnection
from tap_workday_raas.oauth_middleware import WorkdayOAuthTokenProvider

PUBLIC = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443))]
PRIVATE = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", 443))]


@pytest.fixture(autouse=True)
def no_environment_proxy(monkeypatch):
    for key in ("https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY"):
        monkeypatch.delenv(key, raising=False)


def test_socket_connect_uses_the_only_resolved_sockaddr():
    connection = _PublicHTTPSConnection("api.example", timeout=7, source_address=("0.0.0.0", 0),
                                        socket_options=[(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)])
    with mock.patch("tap_workday_raas.url_routing.socket.getaddrinfo", side_effect=[PUBLIC, PRIVATE]) as resolver, \
            mock.patch("tap_workday_raas.url_routing.socket.socket") as factory:
        assert connection._new_conn() is factory.return_value
    resolver.assert_called_once()
    factory.assert_called_once_with(socket.AF_INET, socket.SOCK_STREAM, 6)
    factory.return_value.connect.assert_called_once_with(PUBLIC[0][4])
    factory.return_value.settimeout.assert_called_once_with(7)
    factory.return_value.bind.assert_called_once_with(("0.0.0.0", 0))
    factory.return_value.setsockopt.assert_called_once_with(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    assert connection.host == "api.example"


@pytest.mark.parametrize("address", ["127.0.0.1", "10.0.0.1", "169.254.169.254", "::1", "fc00::1", "fe80::1", "::ffff:127.0.0.1"])
def test_connection_rejects_every_private_answer_before_socket_creation(address):
    answers = PUBLIC + [(socket.AF_INET6, socket.SOCK_STREAM, 6, "", (address, 443, 0, 0))]
    with mock.patch("tap_workday_raas.url_routing.socket.getaddrinfo", return_value=answers), \
            mock.patch("tap_workday_raas.url_routing.socket.socket") as factory:
        with pytest.raises(NewConnectionError):
            _PublicHTTPSConnection("api.example")._new_conn()
    factory.assert_not_called()


def test_ipv6_fallback_closes_failed_socket_and_never_resolves_again():
    ipv6 = (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("2606:4700:4700::1111", 443, 0, 0))
    first, second = mock.Mock(), mock.Mock()
    first.connect.side_effect = OSError("unreachable")
    with mock.patch("tap_workday_raas.url_routing.socket.getaddrinfo", return_value=PUBLIC + [ipv6]) as resolver, \
            mock.patch("tap_workday_raas.url_routing.socket.socket", side_effect=[first, second]):
        assert _PublicHTTPSConnection("api.example")._new_conn() is second
    resolver.assert_called_once()
    first.close.assert_called_once_with()
    second.connect.assert_called_once_with(ipv6[4])
    second.settimeout.assert_called_once_with(None)


@pytest.mark.parametrize("failure,expected", [(socket.gaierror("not found"), NameResolutionError),
                                              (socket.timeout("timeout"), ConnectTimeoutError),
                                              (OSError("unreachable"), NewConnectionError)])
def test_native_urllib3_connection_errors(failure, expected):
    with mock.patch("tap_workday_raas.url_routing.socket.getaddrinfo", return_value=PUBLIC) as resolver, \
            mock.patch("tap_workday_raas.url_routing.socket.socket") as factory:
        if isinstance(failure, socket.gaierror):
            resolver.side_effect = failure
        else:
            factory.return_value.connect.side_effect = failure
        with pytest.raises(expected):
            _PublicHTTPSConnection("api.example")._new_conn()
        if not isinstance(failure, socket.gaierror):
            factory.return_value.close.assert_called_once_with()


def test_empty_dns_answer_uses_native_connection_error():
    with mock.patch("tap_workday_raas.url_routing.socket.getaddrinfo", return_value=[]), \
            mock.patch("tap_workday_raas.url_routing.socket.socket") as factory:
        with pytest.raises(NewConnectionError):
            _PublicHTTPSConnection("api.example")._new_conn()
    factory.assert_not_called()


def test_real_request_pins_socket_and_preserves_tls_hostname_and_verification():
    fake_socket = mock.MagicMock()
    fake_socket.makefile.return_value = io.BytesIO(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK")
    with PublicHttpsSession() as session, \
            mock.patch("tap_workday_raas.url_routing.socket.getaddrinfo", side_effect=[PUBLIC, PUBLIC, PRIVATE]) as resolver, \
            mock.patch("tap_workday_raas.url_routing.socket.socket", return_value=fake_socket), \
            mock.patch("urllib3.connection._ssl_wrap_socket_and_match_hostname",
                       return_value=(fake_socket, True)) as tls:
        response = session.get("https://api.example/report", timeout=3)
    assert response.status_code == 200
    assert response.content == b"OK"
    assert resolver.call_count == 2  # Early send check plus the authoritative socket resolution.
    fake_socket.connect.assert_called_once_with(PUBLIC[0][4])
    assert tls.call_args.kwargs["server_hostname"] == "api.example"
    assert tls.call_args.kwargs["cert_reqs"] == "CERT_REQUIRED"
    assert tls.call_args.kwargs["assert_hostname"] is None


def test_rebinding_between_send_and_connection_fails_closed():
    with PublicHttpsSession() as session, \
            mock.patch("tap_workday_raas.url_routing.socket.getaddrinfo", side_effect=[PUBLIC, PRIVATE]) as resolver, \
            mock.patch("tap_workday_raas.url_routing.socket.socket") as factory:
        with pytest.raises(requests.exceptions.ConnectionError, match="public HTTPS"):
            session.get("https://api.example/report")
    assert resolver.call_count == 2
    factory.assert_not_called()


def test_pools_are_reused_and_adapter_customization_is_not_global():
    with PublicHttpsSession() as first, PublicHttpsSession() as second:
        manager = first.get_adapter("https://").poolmanager
        pool = manager.connection_from_url("https://api.example")
        assert manager.connection_from_url("https://api.example/another") is pool
        assert pool.ConnectionCls is _PublicHTTPSConnection
        assert second.get_adapter("https://").poolmanager is not manager
        assert second.get_adapter("https://").poolmanager.connection_from_url("https://api.example") is not pool
        ordinary = HTTPAdapter()
        try:
            assert ordinary.poolmanager.pool_classes_by_scheme["https"] is HTTPSConnectionPool
            assert HTTPSConnectionPool.ConnectionCls is HTTPSConnection
        finally:
            ordinary.close()


@pytest.mark.parametrize("source", ["explicit", "session", "environment", "direct_send"])
def test_proxy_configuration_is_rejected_truthfully(monkeypatch, source):
    proxy = "http://proxy.example:8080"
    with PublicHttpsSession() as session, \
            mock.patch("tap_workday_raas.url_routing.socket.getaddrinfo", return_value=PUBLIC), \
            mock.patch("tap_workday_raas.url_routing.socket.socket") as factory:
        kwargs = {}
        if source == "explicit":
            kwargs["proxies"] = {"https": proxy}
        elif source == "session":
            session.proxies["https"] = proxy
        else:
            monkeypatch.setenv("HTTPS_PROXY", proxy)
        with pytest.raises(requests.exceptions.ProxyError, match="do not support proxies"):
            if source == "direct_send":
                session.send(requests.Request("GET", "https://api.example").prepare())
            else:
                session.get("https://api.example", **kwargs)
    factory.assert_not_called()


def test_token_exchange_uses_the_same_pinned_connection_pool():
    provider = WorkdayOAuthTokenProvider.from_config(dict(
        client_id="client", client_secret="secret", token_url="https://auth.example/token", access_token="cached"))
    try:
        assert isinstance(provider._http, PublicHttpsSession)
        assert provider._http.get_adapter("https://").poolmanager.connection_from_url(
            "https://auth.example").ConnectionCls is _PublicHTTPSConnection
    finally:
        provider._http.close()
