import io
import json

import pytest
import requests
from requests.adapters import BaseAdapter

from tap_workday_raas import client
from tap_workday_raas.endpoints import WorkdaySession, resolve_api_url


REPORT = "https://legacy.workday.com/ccx/service/customreport2/tenant/owner/My%20Report?Prompt=A%2FB&format=xml"
ROUTE = "/ccx/service/customreport2/tenant/owner/My%20Report"
TOKEN_URL = "https://identity.example/custom/token"


class ReportAdapter(BaseAdapter):
    def __init__(self, tokens=(), reject_first=False):
        self.tokens = iter(tokens)
        self.reject_first = reject_first
        self.calls = []

    def send(self, request, **kwargs):
        self.calls.append((request.method, request.url, request.headers.get("Authorization"), kwargs["verify"]))
        response = requests.Response()
        response.request = request
        response.url = request.url
        response.status_code = 200
        if request.url == TOKEN_URL:
            body = json.dumps(next(self.tokens)).encode()
        elif self.reject_first:
            self.reject_first = False
            response.status_code = 401
            body = b""
        elif "xsds" in request.url:
            body = b"<schema/>"
        else:
            body = b'{"Report_Entry": [{"id": "1"}, {"id": "2"}]}'
        response.raw = io.BytesIO(body)
        return response

    def close(self):
        pass


def config(base_url=None, oauth=False):
    result = {"username": "u", "password": "p", "base_url": base_url}
    if oauth:
        result.update(auth_type="oauth", client_id="id", client_secret="secret",
                      token_url=TOKEN_URL, access_token="seed", oauth_grant_type="refresh_token",
                      refresh_token="refresh")
    return result


def mount_factory(monkeypatch, adapter):
    original = client._session_for_config
    sessions = []

    def factory(cfg):
        session, provider = original(cfg)
        session.mount("https://", adapter)
        if provider:
            provider._http.mount("https://", adapter)
            provider._expires_at = 0
        sessions.append((session, provider))
        return session, provider

    monkeypatch.setattr(client, "_session_for_config", factory)
    return sessions


@pytest.mark.parametrize("base,expected", [
    (None, REPORT),
    ("https://customer.example/proxy/", "https://customer.example/proxy" + ROUTE + "?Prompt=A%2FB&format=xml"),
    ("https://customer.example/proxy/ccx/service/customreport2/tenant/",
     "https://customer.example/proxy" + ROUTE + "?Prompt=A%2FB&format=xml"),
])
def test_report_root_keeps_report_path_and_encoded_prompts(base, expected):
    assert resolve_api_url(REPORT, base) == expected


def test_non_ccx_report_path_is_preserved():
    assert resolve_api_url("https://old.example/reports/Revenue?x=1", "https://new.example/proxy") == (
        "https://new.example/proxy/reports/Revenue?x=1")


@pytest.mark.parametrize("url", ["http://customer.example", "/relative", "https://u:p@example.com", "https://example.com?x=1"])
def test_api_root_requires_https_without_credentials_or_query(url):
    with pytest.raises(ValueError):
        WorkdaySession(url)


def test_basic_stream_uses_custom_base_without_losing_report_or_query(monkeypatch):
    adapter = ReportAdapter()
    sessions = mount_factory(monkeypatch, adapter)
    assert list(client.stream_report(REPORT, config("https://customer.example/proxy"))) == [{"id": "1"}, {"id": "2"}]
    assert [(method, url) for method, url, _, _ in adapter.calls] == [
        ("GET", "https://customer.example/proxy" + ROUTE + "?Prompt=A%2FB&format=json")]
    assert sessions[0][0].verify is True
    assert adapter.calls[0][3] is True


def test_legacy_report_without_override_is_unchanged(monkeypatch):
    adapter = ReportAdapter()
    mount_factory(monkeypatch, adapter)
    assert len(list(client.stream_report(REPORT, config()))) == 2
    assert adapter.calls[0][1] == REPORT.replace("format=xml", "format=json")


def test_instance_url_wins_then_401_refresh_moves_report_to_service_url(monkeypatch):
    adapter = ReportAdapter([
        {"access_token": "first", "instance_url": "https://instance.example/one", "service_url": "https://ignored.example"},
        {"access_token": "second", "service_url": "https://service.example/two"},
    ], reject_first=True)
    mount_factory(monkeypatch, adapter)
    assert len(list(client.stream_report(REPORT, config("https://configured.example/prefix", oauth=True)))) == 2
    assert [(url, auth) for method, url, auth, _ in adapter.calls if method == "GET"] == [
        ("https://instance.example/one" + ROUTE + "?Prompt=A%2FB&format=json", "Bearer first"),
        ("https://service.example/two" + ROUTE + "?Prompt=A%2FB&format=json", "Bearer second"),
    ]
    assert [url for method, url, _, _ in adapter.calls if method == "POST"] == [TOKEN_URL, TOKEN_URL]
    assert all(verify is True for _, _, _, verify in adapter.calls)


def test_xsd_refresh_without_endpoint_falls_back_to_configured_root(monkeypatch):
    adapter = ReportAdapter([
        {"access_token": "first", "instance_url": "https://instance.example/one"},
        {"access_token": "second"},
    ], reject_first=True)
    mount_factory(monkeypatch, adapter)
    assert client.download_xsd(REPORT, config("https://configured.example/prefix", oauth=True)) == "<schema/>"
    assert [(url, auth) for method, url, auth, _ in adapter.calls if method == "GET"] == [
        ("https://instance.example/one" + ROUTE + "?xsds", "Bearer first"),
        ("https://configured.example/prefix" + ROUTE + "?xsds", "Bearer second"),
    ]


def test_missing_config_and_token_endpoint_keeps_legacy_report(monkeypatch):
    adapter = ReportAdapter([{"access_token": "first"}])
    mount_factory(monkeypatch, adapter)
    assert len(list(client.stream_report(REPORT, config(oauth=True)))) == 2
    assert adapter.calls[-1][1] == REPORT.replace("format=xml", "format=json")


def test_token_cannot_downgrade_api_to_http(monkeypatch):
    adapter = ReportAdapter([{"access_token": "first", "instance_url": "http://insecure.example"}])
    mount_factory(monkeypatch, adapter)
    with pytest.raises(client.SymonException) as error:
        list(client.stream_report(REPORT, config(oauth=True)))
    assert error.value.code == "workday.OAuthError"
    assert [method for method, _, _, _ in adapter.calls] == ["POST"]


def test_report_proxy_path_is_not_discarded():
    assert resolve_api_url(
        "https://old.example/reports/ccx/custom/report?x=1", "https://new.example/proxy"
    ) == "https://new.example/proxy/reports/ccx/custom/report?x=1"
