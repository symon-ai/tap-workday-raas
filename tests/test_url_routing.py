"""Exercise real request preparation at the SOAP/report transport boundary."""
import json
from unittest import mock

import pytest
import requests
from requests.adapters import BaseAdapter

from tap_workday_raas.oauth_middleware import WorkdayOAuthError, WorkdayOAuthTokenProvider
from tap_workday_raas.url_routing import WorkdayApiSession, validate_base_url
from tap_workday_raas.client import _session_for_config, download_xsd, stream_report


class RecordingAdapter(BaseAdapter):
    def __init__(self, statuses=()):
        self.requests = []
        self.statuses = iter(statuses)

    def send(self, request, **kwargs):
        self.requests.append((request, kwargs))
        response = requests.Response()
        response.status_code = next(self.statuses, 200)
        response._content = b'{"Report_Entry": []}'
        response._content_consumed = True
        response.request = request
        response.url = request.url
        return response

    def close(self):
        pass


def token_response(**metadata):
    response = requests.Response()
    response.status_code = 200
    response._content = json.dumps(dict(access_token="opaque-token", expires_in=3600, **metadata)).encode()
    return response


def session_for(config):
    return _session_for_config(config)


def oauth_config(**extra):
    return dict(auth_type="oauth", client_id="client", client_secret="secret",
                token_url="https://auth.example/ccx/oauth2/tenant/token", **extra)


def consume(session, provider, path="/ccx/service/tenant/Payroll/v38.0?xsds"):
    download_xsd("https://legacy.example" + path, {}, session=session, oauth_provider=provider)


@pytest.mark.parametrize("metadata,expected", [
    ({}, "https://configured.example/gateway"),
    ({"instance_url": "https://instance.example", "service_url": "https://ignored.example"}, "https://instance.example"),
    ({"service_url": "https://service.example"}, "https://service.example"),
])
def test_config_and_token_destination_reach_real_transport(metadata, expected):
    with mock.patch.object(WorkdayOAuthTokenProvider, "_post_token", return_value=token_response(**metadata)) as exchange:
        session, provider = session_for(oauth_config(base_url="https://configured.example/gateway/"))
        adapter = RecordingAdapter()
        session.mount("https://", adapter)
        consume(session, provider)
        consume(session, provider)
        assert exchange.call_count == 1  # Cached token retains the destination.
        assert provider._token_url == "https://auth.example/ccx/oauth2/tenant/token"
    assert [r.url for r, _ in adapter.requests] == [expected + "/ccx/service/tenant/Payroll/v38.0?xsds"] * 2
    assert all(r.headers["Authorization"] == "Bearer opaque-token" for r, _ in adapter.requests)
    assert all(options["verify"] is True for _, options in adapter.requests)


@pytest.mark.parametrize("metadata,expected", [
    ({"instance_url": "https://refreshed.example"}, "https://refreshed.example"),
    ({"service_url": "https://service.example"}, "https://service.example"),
    ({}, "https://configured.example"),
])
def test_expiry_refresh_reselects_destination(metadata, expected):
    with mock.patch.object(WorkdayOAuthTokenProvider, "_post_token", side_effect=[
        token_response(instance_url="https://initial.example"), token_response(**metadata)
    ]) as exchange:
        session, provider = session_for(oauth_config(base_url="https://configured.example"))
        adapter = RecordingAdapter()
        session.mount("https://", adapter)
        consume(session, provider)
        provider._expires_at = 0
        consume(session, provider)
        assert exchange.call_count == 2
    assert [r.url for r, _ in adapter.requests] == [
        "https://initial.example/ccx/service/tenant/Payroll/v38.0?xsds",
        expected + "/ccx/service/tenant/Payroll/v38.0?xsds",
    ]


def test_basic_auth_and_legacy_url_are_unchanged_without_base():
    session, provider = session_for(dict(username="user", password="pass"))
    adapter = RecordingAdapter()
    session.mount("https://", adapter)
    consume(session, provider)
    assert adapter.requests[0][0].url == "https://legacy.example/ccx/service/tenant/Payroll/v38.0?xsds"
    assert provider is None


def test_configured_base_routes_basic_auth_without_token_exchange():
    session, provider = session_for(dict(username="user", password="pass", base_url="https://configured.example/root"))
    adapter = RecordingAdapter()
    session.mount("https://", adapter)
    consume(session, provider)
    assert adapter.requests[0][0].url == "https://configured.example/root/ccx/service/tenant/Payroll/v38.0?xsds"
    assert provider is None


@pytest.mark.parametrize("value", ["http://unsafe.example", "https://user:pass@host.example", "https://host.example/?token=secret", "https://host.example/#fragment", "//host.example", "https://host.example:bad", "https://host.example\\@other.example", "https://host.example/\n"])
def test_unsafe_base_is_rejected(value):
    with pytest.raises(ValueError):
        validate_base_url(value)


def test_invalid_exchange_destination_does_not_become_a_cached_token():
    with mock.patch.object(WorkdayOAuthTokenProvider, "_post_token", return_value=token_response(instance_url="http://unsafe.example")):
        with pytest.raises(WorkdayOAuthError, match="invalid API base URL"):
            session_for(oauth_config())


@pytest.mark.parametrize("metadata,expected", [
    ({"instance_url": "https://refreshed.example"}, "https://refreshed.example"),
    ({"service_url": "https://service.example"}, "https://service.example"),
    ({}, "https://configured.example"),
])
def test_raas_stream_401_uses_refreshed_destination(metadata, expected):
    with mock.patch.object(WorkdayOAuthTokenProvider, "_post_token", side_effect=[
        token_response(instance_url="https://initial.example"), token_response(**metadata)
    ]):
        session, provider = session_for(oauth_config(base_url="https://configured.example"))
        adapter = RecordingAdapter([401, 200])
        session.mount("https://", adapter)
        with mock.patch.dict(stream_report.__globals__, {"_session_for_config": lambda _: (session, provider)}):
            assert list(stream_report("https://legacy.example/ccx/service/customreport2/tenant/owner/report?arg=1", {})) == []
    assert [r.url for r, _ in adapter.requests] == [
        "https://initial.example/ccx/service/customreport2/tenant/owner/report?arg=1&format=json",
        expected + "/ccx/service/customreport2/tenant/owner/report?arg=1&format=json",
    ]


def test_platform_cached_token_routes_base_before_any_exchange():
    with mock.patch.object(WorkdayOAuthTokenProvider, "_post_token") as exchange:
        session, provider = session_for(oauth_config(base_url="https://cached.example", access_token="cached"))
        adapter = RecordingAdapter()
        session.mount("https://", adapter)
        consume(session, provider)
        exchange.assert_not_called()
    assert adapter.requests[0][0].url == "https://cached.example/ccx/service/tenant/Payroll/v38.0?xsds"
    assert adapter.requests[0][0].headers["Authorization"] == "Bearer cached"


def test_exchange_without_metadata_preserves_legacy_report_destination():
    with mock.patch.object(WorkdayOAuthTokenProvider, "_post_token", return_value=token_response()):
        session, provider = session_for(oauth_config())
        adapter = RecordingAdapter()
        session.mount("https://", adapter)
        consume(session, provider)
        provider.force_refresh()
        consume(session, provider)
    assert [r.url for r, _ in adapter.requests] == ["https://legacy.example/ccx/service/tenant/Payroll/v38.0?xsds"] * 2
