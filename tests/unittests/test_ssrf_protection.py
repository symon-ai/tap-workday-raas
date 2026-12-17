import socket
import unittest
from unittest import mock

import requests

from tap_workday_raas.client import _safe_get, validate_outbound_url


class TestSsrfProtection(unittest.TestCase):
    def test_rejects_non_https_and_private_urls(self):
        for bad in [
            "http://wd2-impl-services1.workday.com/ccx/service/customreport2/t/u/r",
            "https://169.254.169.254/latest/meta-data/",
            "https://127.0.0.1/report",
            "https://LOCALHOST./report",
            "https://sub.localhost/report",
            "https://10.0.0.1/internal",
            "https://100.64.0.1/cgnat",
            "https://[::1]/report",
            "https://user:pass@wd2-impl-services1.workday.com/report",
        ]:
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    validate_outbound_url(bad)

    def test_rejects_dns_rebinding_to_private_ip(self):
        fake_addr = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", 443))]
        with mock.patch("tap_workday_raas.client.socket.getaddrinfo", return_value=fake_addr):
            with self.assertRaises(ValueError):
                validate_outbound_url("https://rebind.attacker.example/ccx/service/customreport2/t/u/r")

    def test_rejects_dns_lookup_failure(self):
        with mock.patch("tap_workday_raas.client.socket.getaddrinfo", side_effect=socket.gaierror("NXDOMAIN")):
            with self.assertRaises(ValueError):
                validate_outbound_url("https://unresolved.attacker.example/ccx/service/customreport2/t/u/r")

    def test_safe_get_blocks_redirect_to_metadata(self):
        public_addr = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))]
        redirect_resp = mock.MagicMock(
            status_code=302,
            headers={"Location": "http://169.254.169.254/latest/meta-data/"},
        )
        session = mock.MagicMock(spec=requests.Session)
        session.get.return_value = redirect_resp
        with mock.patch("tap_workday_raas.client.socket.getaddrinfo", return_value=public_addr):
            with self.assertRaises(ValueError):
                _safe_get(session, "https://wd2-impl-services1.workday.com/ccx/service/customreport2/t/u/r")

    def test_safe_get_strips_credentials_on_cross_origin_redirect(self):
        public_addr = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))]
        redirect_resp = mock.MagicMock(
            status_code=302,
            headers={"Location": "https://cdn.other-origin.example/export.json"},
        )
        final_resp = mock.MagicMock(status_code=200, headers={})
        session = mock.MagicMock(spec=requests.Session)
        session.get.return_value = redirect_resp
        with mock.patch("tap_workday_raas.client.socket.getaddrinfo", return_value=public_addr), mock.patch(
            "tap_workday_raas.client.requests.get", return_value=final_resp
        ) as anon_get:
            resp = _safe_get(
                session,
                "https://wd2-impl-services1.workday.com/ccx/service/customreport2/t/u/r",
                headers={"Authorization": "Bearer secret", "Accept": "application/json"},
                auth=("user", "pass"),
            )
            self.assertIs(resp, final_resp)
            anon_get.assert_called_once()
            _, call_kwargs = anon_get.call_args
            self.assertNotIn("auth", call_kwargs)
            self.assertNotIn("Authorization", call_kwargs["headers"])
            self.assertEqual(call_kwargs["headers"]["Accept"], "application/json")
