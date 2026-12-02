"""Route Workday API requests without changing service paths or token endpoints."""
from urllib.parse import urlsplit, urlunsplit

import requests


def validate_base_url(value):
    if not value:
        return None
    if not isinstance(value, str) or any(ord(c) <= 32 for c in value) or "\\" in value:
        raise ValueError("base_url must be an absolute HTTPS URL without credentials, query or fragment")
    parsed = urlsplit(value)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
            or parsed.password is not None or parsed.query or parsed.fragment):
        raise ValueError("base_url must be an absolute HTTPS URL without credentials, query or fragment")
    parsed.port  # Reject malformed ports before making a request.
    return value.rstrip("/")


class WorkdayApiSession(requests.Session):
    """Route WSDL loads, imported schemas and SOAP/report requests at request time."""

    def __init__(self, base_url=None):
        super().__init__()
        self.base_url = validate_base_url(base_url)
        self.oauth_provider = None

    def request(self, method, url, **kwargs):
        base_url = self.base_url
        if self.oauth_provider is not None:
            # Refresh before choosing the destination: an exchange can move the API host.
            self.headers["Authorization"] = "Bearer " + self.oauth_provider.get_access_token()
            base_url = self.oauth_provider._api_base_url or base_url
        if base_url:
            base = urlsplit(base_url)
            original = urlsplit(url)
            prefix = base.path.rstrip("/")
            path = original.path
            if prefix and path != prefix and not path.startswith(prefix + "/"):
                path = prefix + "/" + path.lstrip("/")
            url = urlunsplit((base.scheme, base.netloc, path, original.query, original.fragment))
        return super().request(method, url, **kwargs)
