import ipaddress
import socket
from urllib.parse import urlsplit

from requests.adapters import HTTPAdapter
from requests.exceptions import InvalidSchema
from urllib3.connection import HTTPSConnection
from urllib3.connectionpool import HTTPSConnectionPool
from urllib3.exceptions import ConnectTimeoutError, NameResolutionError, NewConnectionError


def _public_addresses(host, port):
    addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    if not addresses:
        raise ValueError("Workday API host has no public addresses")
    for _, _, _, _, address in addresses:
        ip = ipaddress.ip_address(address[0])
        ip = getattr(ip, "ipv4_mapped", None) or ip
        if not ip.is_global or ip.is_multicast:
            raise ValueError("Workday API host must resolve only to public addresses")
    return addresses


class _PublicHTTPSConnection(HTTPSConnection):
    def set_tunnel(self, host, port=None, headers=None, scheme="http"):
        # CONNECT must use the checked IP, while TLS still verifies the origin name.
        address = _public_addresses(host, port or 443)[0][4][0]
        self.server_hostname = self.server_hostname or host
        super().set_tunnel(address, port=port, headers=headers, scheme=scheme)

    def _new_conn(self):
        if self._tunnel_host is not None:
            # The configured proxy is trusted; set_tunnel pinned its destination.
            return super()._new_conn()
        try:
            addresses = _public_addresses(self._dns_host, self.port)
        except socket.gaierror as error:
            raise NameResolutionError(self.host, self, error) from error
        error = None
        for family, socktype, proto, _, address in addresses:
            sock = None
            try:
                sock = socket.socket(family, socktype, proto)
                for option in self.socket_options or ():
                    sock.setsockopt(*option)
                if self.timeout is not socket._GLOBAL_DEFAULT_TIMEOUT:
                    sock.settimeout(self.timeout)
                if self.source_address:
                    sock.bind(self.source_address)
                # No second hostname lookup: connect to this validated sockaddr.
                sock.connect(address)
                return sock
            except OSError as caught:
                error = caught
                if sock is not None:
                    sock.close()
        if isinstance(error, socket.timeout):
            raise ConnectTimeoutError(self, "Workday API connection timed out") from error
        raise NewConnectionError(self, "Workday API connection failed") from error


class _PublicHTTPSConnectionPool(HTTPSConnectionPool):
    ConnectionCls = _PublicHTTPSConnection


class PublicHTTPSAdapter(HTTPAdapter):
    def __init__(self, is_active=None):
        self._is_active = is_active or (lambda: True)
        self._legacy_adapter = HTTPAdapter()
        super().__init__()

    @staticmethod
    def _protect_manager(manager):
        # PoolManager's default mapping is shared; never modify it globally.
        manager.pool_classes_by_scheme = dict(
            manager.pool_classes_by_scheme, https=_PublicHTTPSConnectionPool
        )

    def init_poolmanager(self, *args, **kwargs):
        super().init_poolmanager(*args, **kwargs)
        self._protect_manager(self.poolmanager)

    def proxy_manager_for(self, proxy, **kwargs):
        if proxy.lower().startswith("socks"):
            raise InvalidSchema("Workday API overrides require a direct connection or HTTP CONNECT proxy")
        manager = super().proxy_manager_for(proxy, **kwargs)
        self._protect_manager(manager)
        return manager

    def send(self, request, **kwargs):
        if not self._is_active():
            return self._legacy_adapter.send(request, **kwargs)
        parsed = urlsplit(request.url)
        if (parsed.scheme != "https" or not parsed.hostname
                or parsed.username or parsed.password):
            raise ValueError("Workday requests require a public HTTPS URL without credentials")
        return super().send(request, **kwargs)

    def close(self):
        self._legacy_adapter.close()
        super().close()
