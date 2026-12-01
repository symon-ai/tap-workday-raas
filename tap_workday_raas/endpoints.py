from urllib.parse import urlsplit, urlunsplit

import requests

from tap_workday_raas.public_network import PublicHTTPSAdapter


def validate_base_url(base_url):
    if not base_url:
        return None
    parsed = urlsplit(base_url)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment):
        raise ValueError("Workday base URL must be an absolute HTTPS URL without credentials, query or fragment")
    return base_url.rstrip("/")


def resolve_api_url(url, base_url):
    if not base_url:
        return url
    base = urlsplit(validate_base_url(base_url))
    original = urlsplit(url)
    # A proxy prefix must not replace the Workday service/report route.
    path = original.path
    route = path.strip("/").split("/") if path.strip("/") else []
    prefix = base.path.strip("/").split("/") if base.path.strip("/") else []
    overlap = 0
    for size in range(min(len(prefix), len(route)), 0, -1):
        if prefix[-size:] == route[:size]:
            overlap = size
            break
    path = "/" + "/".join(prefix + route[overlap:])
    if original.path.endswith("/") and not path.endswith("/"):
        path += "/"
    return urlunsplit((base.scheme, base.netloc, path, original.query, original.fragment))


class WorkdaySession(requests.Session):
    def __init__(self, base_url=None):
        super().__init__()
        self.configured_base_url = validate_base_url(base_url)
        self.oauth_provider = None
        self.mount("https://", PublicHTTPSAdapter(lambda: bool(self.base_url)))

    @property
    def base_url(self):
        return (self.oauth_provider.base_url if self.oauth_provider else None) or self.configured_base_url

    def refresh_auth(self):
        if self.oauth_provider is not None:
            self.headers["Authorization"] = "Bearer " + self.oauth_provider.get_access_token()

    def request(self, method, url, **kwargs):
        self.refresh_auth()
        return super().request(method, resolve_api_url(url, self.base_url), **kwargs)

    def send(self, request, **kwargs):
        if self.base_url and urlsplit(request.url).scheme != "https":
            raise ValueError("Workday API overrides require HTTPS, including redirects")
        return super().send(request, **kwargs)

