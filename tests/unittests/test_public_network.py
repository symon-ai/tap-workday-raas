import io
import json
import socket
import ssl
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests
import urllib3.connection
from urllib3 import PoolManager
from urllib3.connectionpool import HTTPSConnectionPool

from tap_workday_raas.endpoints import WorkdaySession
from tap_workday_raas.oauth_middleware import WorkdayOAuthError, WorkdayOAuthTokenProvider


PUBLIC = "93.184.216.34"
ROUTE = "/ccx/service/tenant/Human_Resources/v37.2?wsdl"
LEGACY = "https://legacy.example" + ROUTE


def response(status="200 OK", headers="", body=b"ok"):
    return (f"HTTP/1.1 {status}\r\nContent-Length: {len(body)}\r\n"
            f"Connection: close\r\n{headers}\r\n").encode() + body


@pytest.fixture
def wire(monkeypatch):
    state = SimpleNamespace(dns=[], connects=[], sent=[], tls=[], responses=[],
                            addresses={}, sockets=[])

    def lookup(host, port, *args, **kwargs):
        state.dns.append(host)
        values = state.addresses.get(host, [PUBLIC])
        return [(socket.AF_INET6 if ":" in ip else socket.AF_INET,
                 socket.SOCK_STREAM, 6, "", (ip, port, 0, 0) if ":" in ip else (ip, port))
                for ip in values]

    class Socket:
        def __init__(self, *args, **kwargs):
            state.sockets.append(self)

        def setsockopt(self, *args):
            pass

        def settimeout(self, *args):
            pass

        def bind(self, *args):
            pass

        def connect(self, address):
            state.connects.append(address)

        def sendall(self, data):
            state.sent.append(data)

        def makefile(self, *args, **kwargs):
            return io.BytesIO(state.responses.pop(0) if state.responses else response())

        def close(self):
            pass

    def tls(**kwargs):
        state.tls.append(kwargs)
        return urllib3.connection._WrappedAndVerifiedSocket(kwargs["sock"], True)

    monkeypatch.setattr(socket, "getaddrinfo", lookup)
    monkeypatch.setattr(socket, "socket", Socket)
    monkeypatch.setattr(urllib3.connection, "_ssl_wrap_socket_and_match_hostname", tls)
    return state


def session(base_url="https://customer.example/proxy"):
    result = WorkdaySession(base_url)
    result.trust_env = False
    result.auth = ("worker", "secret")
    return result


@pytest.mark.parametrize("host,addresses", [
    ("127.0.0.1", ["127.0.0.1"]),
    ("10.0.0.8", ["10.0.0.8"]),
    ("[::1]", ["::1"]),
    ("[::ffff:127.0.0.1]", ["::ffff:127.0.0.1"]),
    ("internal.customer.example", ["192.168.1.1"]),
    ("mixed.customer.example", [PUBLIC, "169.254.169.254"]),
    ("multicast.customer.example", ["224.0.0.1"]),
])
def test_configured_api_rejects_non_public_socket_destinations(wire, host, addresses):
    wire.addresses[host.strip("[]")] = addresses
    with session("https://" + host + "/proxy") as http:
        with pytest.raises(ValueError, match="public addresses"):
            http.get(LEGACY)
    assert wire.connects == []
    assert wire.sent == []


def test_public_route_uses_checked_ip_with_original_tls_identity(wire):
    with session() as http:
        assert http.get(LEGACY).text == "ok"
    assert wire.dns == ["customer.example"]
    assert wire.connects == [(PUBLIC, 443)]
    request = b"".join(wire.sent)
    assert b"GET /proxy/ccx/service/tenant/Human_Resources/v37.2?wsdl HTTP/1.1" in request
    assert b"Host: customer.example" in request
    assert b"Authorization: Basic " in request
    assert wire.tls[0]["server_hostname"] == "customer.example"
    assert wire.tls[0]["cert_reqs"] in (ssl.CERT_REQUIRED, "CERT_REQUIRED")
    assert wire.tls[0]["assert_fingerprint"] is None
    assert PoolManager().pool_classes_by_scheme["https"] is HTTPSConnectionPool


def test_no_second_dns_lookup_can_rebind_the_connected_address(wire, monkeypatch):
    original = socket.getaddrinfo

    def rebinding(host, *args, **kwargs):
        result = original(host, *args, **kwargs)
        wire.addresses[host] = ["127.0.0.1"]
        return result

    monkeypatch.setattr(socket, "getaddrinfo", rebinding)
    with session() as http:
        assert http.get(LEGACY).status_code == 200
        with pytest.raises(ValueError, match="public addresses"):
            http.get(LEGACY)
    assert wire.connects == [(PUBLIC, 443)]
    assert wire.dns == ["customer.example", "customer.example"]


@pytest.mark.parametrize("target", ["https://127.0.0.1/private", "https://internal.example/private",
                                    "http://customer.example/insecure"])
def test_redirects_cannot_escape_public_https_boundary(wire, target):
    wire.addresses.update({"127.0.0.1": ["127.0.0.1"], "internal.example": ["10.0.0.2"]})
    wire.responses = [response("302 Found", "Location: " + target + "\r\n")]
    with session() as http:
        with pytest.raises(ValueError, match="public addresses|require HTTPS"):
            http.get(LEGACY)
    assert wire.connects == [(PUBLIC, 443)]
    assert len(wire.tls) == 1


def test_public_redirect_preserves_its_path_and_query(wire):
    wire.responses = [response("302 Found", "Location: https://cdn.customer.example/wsdl/common.xsd?v=2\r\n")]
    with session() as http:
        assert http.get(LEGACY).text == "ok"
    assert wire.dns == ["customer.example", "cdn.customer.example"]
    assert b"GET /wsdl/common.xsd?v=2 HTTP/1.1" in b"".join(wire.sent)
    assert [call["server_hostname"] for call in wire.tls] == ["customer.example", "cdn.customer.example"]


@pytest.mark.parametrize("field", ["instance_url", "service_url"])
@pytest.mark.parametrize("target,ip", [("https://127.0.0.1/proxy", "127.0.0.1"),
                                      ("https://internal.example/proxy", "10.1.2.3")])
def test_token_refresh_cannot_redirect_worker_credentials_to_private_network(wire, field, target, ip):
    wire.addresses[target.split("/")[2]] = [ip]
    tokens = []
    for body in ({"access_token": "first", "instance_url": "https://public.customer.example/api"},
                 {"access_token": "refreshed", field: target}):
        token = requests.Response()
        token.status_code = 200
        token._content = json.dumps(body).encode()
        tokens.append(token)
    token_http = requests.Session()
    token_http.post = Mock(side_effect=tokens)
    provider = WorkdayOAuthTokenProvider("id", "secret", "https://identity.example/token", session=token_http)
    with session() as http:
        http.auth = None
        provider.apply_to_session(http)
        assert http.get(LEGACY).status_code == 200
        provider.force_refresh()
        with pytest.raises(ValueError, match="public addresses"):
            http.get(LEGACY)
    assert token_http.post.call_count == 2
    assert wire.connects == [(PUBLIC, 443)]
    assert b"Authorization: Bearer first" in b"".join(wire.sent)
    assert b"refreshed" not in b"".join(wire.sent)


def test_connect_proxy_receives_checked_ip_but_tls_keeps_origin(wire):
    wire.addresses["proxy.example"] = ["10.0.0.9"]
    wire.responses = [b"HTTP/1.1 200 Connection established\r\n\r\n", response()]
    with session() as http:
        http.proxies = {"https": "http://proxy.example:8080"}
        assert http.get(LEGACY).text == "ok"
    assert wire.dns == ["customer.example", "proxy.example"]
    assert wire.connects == [("10.0.0.9", 8080)]
    assert b"CONNECT " + PUBLIC.encode() + b":443 " in b"".join(wire.sent)
    assert wire.tls[0]["server_hostname"] == "customer.example"
    assert wire.tls[0]["cert_reqs"] in (ssl.CERT_REQUIRED, "CERT_REQUIRED")


def test_connect_proxy_cannot_resolve_override_itself(wire):
    wire.addresses["customer.example"] = ["10.0.0.2"]
    with session() as http:
        http.proxies = {"https": "http://proxy.example:8080"}
        with pytest.raises(ValueError, match="public addresses"):
            http.get(LEGACY)
    assert wire.connects == []
    assert wire.sent == []


def test_legacy_no_override_keeps_existing_network_behavior(wire):
    wire.addresses["legacy.example"] = ["10.0.0.3"]
    with session(None) as http:
        assert http.get(LEGACY).status_code == 200
    assert wire.connects == [("10.0.0.3", 443)]
    assert b"GET /ccx/service/tenant/Human_Resources/v37.2?wsdl " in b"".join(wire.sent)


@pytest.fixture
def token_provider():
    provider = WorkdayOAuthTokenProvider.from_config({
        "client_id": "client", "client_secret": "form-secret",
        "token_url": "https://identity.example/oauth/custom/token?tenant=demo",
        "refresh_token": "refresh-secret", "oauth_grant_type": "refresh_token",
        "oauth_token_client_auth": "post_body",
    })
    provider._http.trust_env = False
    try:
        yield provider
    finally:
        provider._http.close()


def token_response(access="opaque-token"):
    return response(headers="Content-Type: application/json\r\n",
                    body=json.dumps({"access_token": access, "expires_in": 3600}).encode())


def token_request(provider, wire, refresh):
    if refresh:
        wire.responses = [token_response()]
        assert provider.get_access_token() == "opaque-token"
        wire.dns.clear()
        wire.connects.clear()
        wire.sent.clear()
        wire.tls.clear()
    return provider.force_refresh if refresh else provider.get_access_token


def test_independent_public_token_transport_acquires_and_refreshes(wire, token_provider):
    wire.responses = [token_response(), token_response("new-opaque-token")]
    assert token_provider.get_access_token() == "opaque-token"
    assert token_provider.force_refresh() == "new-opaque-token"
    assert wire.connects == [(PUBLIC, 443), (PUBLIC, 443)]
    assert wire.dns == ["identity.example", "identity.example"]
    assert [call["server_hostname"] for call in wire.tls] == ["identity.example"] * 2
    assert all(call["cert_reqs"] in (ssl.CERT_REQUIRED, "CERT_REQUIRED") for call in wire.tls)
    sent = b"".join(wire.sent)
    assert sent.count(b"POST /oauth/custom/token?tenant=demo ") == 2
    assert sent.count(b"refresh_token=refresh-secret") == 2
    assert sent.count(b"client_secret=form-secret") == 2
    assert token_provider.base_url is None


@pytest.mark.parametrize("refresh", [False, True])
@pytest.mark.parametrize("addresses", [
    ["127.0.0.1"], ["10.0.0.1"], ["169.254.169.254"], ["100.64.0.1"],
    ["0.0.0.0"], ["::"], ["::1"], ["::ffff:10.0.0.1"], ["224.0.0.1"],
    [PUBLIC, "10.0.0.1"],
])
def test_token_dns_is_checked_on_acquisition_and_refresh(wire, token_provider, addresses, refresh):
    request_token = token_request(token_provider, wire, refresh)
    wire.addresses["identity.example"] = addresses
    with pytest.raises(ValueError, match="public addresses"):
        request_token()
    assert wire.dns == ["identity.example"]
    assert wire.connects == []
    assert wire.sent == []
    assert wire.tls == []


@pytest.mark.parametrize("refresh", [False, True])
@pytest.mark.parametrize("status", [307, 308])
@pytest.mark.parametrize("target", [
    "http://public.example/steal", "http://10.0.0.1/steal",
    "https://internal.example/steal", "https://public.example/steal",
])
def test_token_redirect_never_forwards_form_credentials(wire, token_provider, refresh, status, target):
    request_token = token_request(token_provider, wire, refresh)
    wire.addresses["internal.example"] = ["10.0.0.1"]
    wire.responses = [response(f"{status} Redirect", f"Location: {target}\r\n",
                               json.dumps({"access_token": "must-not-be-accepted"}).encode())]
    with pytest.raises(WorkdayOAuthError, match="redirects are not allowed"):
        request_token()
    assert wire.dns == ["identity.example"]
    assert wire.connects == [(PUBLIC, 443)]
    assert len(wire.tls) == 1
    sent = b"".join(wire.sent)
    assert sent.count(b"POST /oauth/custom/token?tenant=demo ") == 1
    assert sent.count(b"client_secret=form-secret") == 1
    assert sent.count(b"refresh_token=refresh-secret") == 1
    assert b"/steal" not in sent


@pytest.mark.parametrize("refresh", [False, True])
def test_token_http_url_is_rejected_even_without_api_override(wire, token_provider, refresh):
    request_token = token_request(token_provider, wire, refresh)
    token_provider._token_url = "http://identity.example/oauth/token"
    with pytest.raises(ValueError, match="HTTPS"):
        request_token()
    assert wire.dns == []
    assert wire.connects == []
    assert wire.sent == []
