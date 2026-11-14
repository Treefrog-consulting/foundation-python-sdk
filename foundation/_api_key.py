"""How the SDK holds an API key: where it comes from, what of it may be shown,
and the one place it is sent.

The key lives only in a session's headers, as an :class:`ApiKey`. Printing the
client, its session's headers or the headers of a failed request shows the
masked form; the value itself is still there for code that asks for it.
"""

from __future__ import annotations

import os
import re

import requests

API_KEY_HEADER = "X-API-Key"
API_KEY_ENV_VAR = "FOUNDATION_API_KEY"

#: Visible ASCII. Anything else cannot travel in the header, and requests
#: reports a bad header value by quoting it in the exception message.
_SENDABLE = re.compile(r"[!-~]+")


def shown_api_key(api_key: str) -> str:
    """The key as it may appear in a repr, a log or a message.

    ``fnd_<stage>_<slug>`` is not secret; the rest is. Cut from the left, so a
    secret holding an underscore cannot widen what is shown, and anything not in
    that format shows nothing at all.
    """
    parts = api_key.split("_", 3)
    if len(parts) == 4 and parts[0] == "fnd" and all(parts):
        return f"{parts[0]}_{parts[1]}_{parts[2]}_***"
    return "***"


class ApiKey(str):
    """An API key: the key itself as text, only its public part as a repr.

    requests and urllib3 keep header values in their dicts and stack frames, so
    this is what a dump of those, or a traceback printed with its locals, shows.
    """

    def __repr__(self) -> str:
        return repr(shown_api_key(self))


def resolve_api_key(api_key: str | None) -> ApiKey:
    """Return the key to use: the argument, or else the environment variable.

    Raises:
        ValueError: If neither is set, or the value cannot be a key. The message
            never repeats the value.
    """
    key = os.environ.get(API_KEY_ENV_VAR) if api_key is None else api_key
    if isinstance(key, str):
        # A key read from a file or a .env line keeps its line ending.
        key = ApiKey(key.strip())
    if not key:
        raise ValueError(
            f"No API key. Pass api_key= or set the {API_KEY_ENV_VAR} environment "
            "variable. Keys are created in Admin UI at General > API Keys."
        )
    if not (isinstance(key, ApiKey) and _SENDABLE.fullmatch(key)):
        raise ValueError(
            "The API key is not usable: a key is one unbroken run of visible "
            "ASCII characters. Copy it again from where you saved it."
        )
    return key


class ApiKeySession(requests.Session):
    """A session that keeps the API key off other hosts."""

    def rebuild_auth(
        self, prepared_request: requests.PreparedRequest, response: requests.Response
    ) -> None:
        """Take the key off a redirect that leaves the origin.

        requests does this for ``Authorization`` and for no other header, so a
        redirect to a presigned URL would otherwise hand the key to that host.
        """
        super().rebuild_auth(prepared_request, response)
        if self.should_strip_auth(response.request.url, prepared_request.url):
            prepared_request.headers.pop(API_KEY_HEADER, None)
