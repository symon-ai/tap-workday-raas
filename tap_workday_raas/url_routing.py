"""Route Workday requests and validate destinations before every transport send."""
import ipaddress
import socket
from urllib.parse import urlsplit, urlunsplit

import requests


def _require_public_address(address):
    address = ipaddress.ip_address(address)
    if not address.is_global or address.is_multicast:
        raise ValueError("Workday destinations must use public IP addresses")
    if address.version == 6 and address.ipv4_mapped is not None:
        _require_public_address(address.ipv4_mapped)


def _https_destination(value):
    if not isinstance(value, str) or any(ord(c) <= 32 for c in value) or "\\" in value:
        raise ValueError("Workday destinations must be absolute HTTPS URLs")
    parsed = urlsplit(value)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
            or parsed.password is not None or parsed.fragment):
        raise ValueError("Workday destinations must be absolute HTTPS URLs without credentials or fragments")
    parsed.port
    try:
        address = ipaddress.ip_address(parsed.hostname)
    except ValueError:
        pass
    else:
        _require_public_address(address)
    return parsed


def validate_base_url(value):
    if not value:
        return None
    parsed = _https_destination(value)
    if parsed.query:
        raise ValueError("base_url must not contain a query")
    return value.rstrip("/")


class PublicHttpsSession(requests.Session):
    """Validate each send; DNS is checked here, not pinned to the Requests socket."""

    def send(self, request, **kwargs):
        try:
            destination = _https_destination(request.url)
            addresses = socket.getaddrinfo(
                destination.hostname, destination.port or 443, type=socket.SOCK_STREAM
            )
            if not addresses:
                raise ValueError("Workday destination did not resolve")
            for _, _, _, _, sockaddr in addresses:
                _require_public_address(sockaddr[0])
        except (ValueError, OSError) as exc:
            raise requests.exceptions.InvalidURL("Workday destination must resolve to public HTTPS") from exc
        return super().send(request, **kwargs)


class WorkdayApiSession(PublicHttpsSession):
    """Route WSDL loads, imported schemas and SOAP/report requests at request time."""

    def __init__(self, base_url=None):
        super().__init__()
        self.base_url = validate_base_url(base_url)
        self.oauth_provider = None
        self._routing_prefixes = set()
        self._remember_prefix(self.base_url)

    def _remember_prefix(self, base_url):
        if base_url:
            prefix = urlsplit(base_url).path.rstrip("/")
            if prefix:
                self._routing_prefixes.add(prefix)

    def request(self, method, url, **kwargs):
        base_url = self.base_url
        if self.oauth_provider is not None:
            self._remember_prefix(self.oauth_provider._api_base_url)
            # Refresh before choosing the destination: an exchange can move the API host.
            self.headers["Authorization"] = "Bearer " + self.oauth_provider.get_access_token()
            base_url = self.oauth_provider._api_base_url or base_url
        self._remember_prefix(base_url)
        original = urlsplit(url)
        path = original.path
        # WSDL addresses can already contain a previously applied proxy prefix.
        for prefix in sorted(self._routing_prefixes, key=len, reverse=True):
            if path == prefix or path.startswith(prefix + "/"):
                path = path[len(prefix):]
                break
        base = urlsplit(base_url) if base_url else original
        if base_url:
            prefix = base.path.rstrip("/")
            path = prefix + "/" + path.lstrip("/")
        url = urlunsplit((base.scheme, base.netloc, path, original.query, original.fragment))
        return super().request(method, url, **kwargs)
