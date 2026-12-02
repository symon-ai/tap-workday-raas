"""Route Workday requests and validate destinations before every transport send."""
import ipaddress
import socket
import sys
from urllib.parse import urlsplit, urlunsplit

import requests

from requests.adapters import HTTPAdapter
from requests.utils import resolve_proxies
from urllib3.connection import HTTPSConnection
from urllib3.connectionpool import HTTPSConnectionPool
from urllib3.exceptions import ConnectTimeoutError, NameResolutionError, NewConnectionError
from urllib3.util import Timeout
from urllib3.util.connection import allowed_gai_family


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


class _PublicHTTPSConnection(HTTPSConnection):
    """Keep urllib3's hostname/TLS handling, but connect to the validated sockaddr."""

    def _new_conn(self):
        try:
            addresses = socket.getaddrinfo(
                self._dns_host, self.port, allowed_gai_family(), socket.SOCK_STREAM
            )
            # Reject mixed public/private answers before opening any socket.
            for _, _, _, _, sockaddr in addresses:
                _require_public_address(sockaddr[0])
            if not addresses:
                raise OSError("getaddrinfo returns an empty list")
            error = None
            for family, socktype, proto, _, sockaddr in addresses:
                sock = None
                try:
                    sock = socket.socket(family, socktype, proto)
                    for option in self.socket_options or ():
                        sock.setsockopt(*option)
                    if self.timeout is not Timeout.DEFAULT_TIMEOUT:
                        sock.settimeout(self.timeout)
                    if self.source_address:
                        sock.bind(self.source_address)
                    # No hostname is passed to a second resolver or connect helper.
                    sock.connect(sockaddr)
                except OSError as exc:
                    error = exc
                    if sock is not None:
                        sock.close()
                else:
                    sys.audit("http.client.connect", self, self.host, self.port)
                    return sock
            raise error
        except ValueError as exc:
            raise NewConnectionError(
                self, "Workday destination must resolve to public HTTPS"
            ) from exc
        except socket.gaierror as exc:
            raise NameResolutionError(self.host, self, exc) from exc
        except socket.timeout as exc:
            raise ConnectTimeoutError(
                self, f"Connection to {self.host} timed out. (connect timeout={self.timeout})"
            ) from exc
        except OSError as exc:
            raise NewConnectionError(self, f"Failed to establish a new connection: {exc}") from exc


class _PublicHTTPSConnectionPool(HTTPSConnectionPool):
    ConnectionCls = _PublicHTTPSConnection


class _PublicHTTPSAdapter(HTTPAdapter):
    def init_poolmanager(self, connections, maxsize, block=False, **pool_kwargs):
        super().init_poolmanager(connections, maxsize, block=block, **pool_kwargs)
        # PoolManager's default mapping is shared; only customize this adapter.
        self.poolmanager.pool_classes_by_scheme = dict(self.poolmanager.pool_classes_by_scheme)
        self.poolmanager.pool_classes_by_scheme["https"] = _PublicHTTPSConnectionPool


class PublicHttpsSession(requests.Session):
    """Validate sends and pin every new socket to its own checked DNS answer."""

    def __init__(self):
        super().__init__()
        self.mount("https://", _PublicHTTPSAdapter())

    def send(self, request, **kwargs):
        try:
            # Early validation also protects redirects before an adapter is selected.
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
        proxies = kwargs.get("proxies")
        if "proxies" not in kwargs:
            proxies = resolve_proxies(request, self.proxies, self.trust_env)
        # A proxy resolves/connects remotely, outside this socket validation boundary.
        if any(value for key, value in (proxies or {}).items() if key != "no_proxy"):
            raise requests.exceptions.ProxyError("Workday public HTTPS sessions do not support proxies")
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
