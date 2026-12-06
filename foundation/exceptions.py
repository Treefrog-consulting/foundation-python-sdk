"""Custom exception types raised by the Foundation SDK.

Everything the SDK raises derives from :class:`FoundationError`, so a caller can
catch the whole surface with one clause. Each type also keeps the base it had
before 0.12 -- ``requests.HTTPError``, ``ValueError`` or ``RuntimeError`` -- so
existing handlers keep working unchanged.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import requests

from ._api_key import API_KEY_ENV_VAR, API_KEY_HEADER, shown_api_key

if TYPE_CHECKING:
    from .models.loss_set_result import LossGroupUploadResult
    from .models.rollup_run import RollupRun

#: Server bodies can be a whole HTML error page; keep enough to identify the
#: failure without turning a traceback into a document.
_MAX_DETAIL = 500


class FoundationError(Exception):
    """Base class for every error raised by the Foundation SDK."""


class FoundationHTTPError(FoundationError, requests.HTTPError):
    """An API call returned a non-2xx response.

    Subclasses identify the common cases. ``response`` and ``request`` are
    carried through from requests, so ``err.response.status_code`` and
    ``err.response.text`` work as they always have.
    """


class AuthenticationError(FoundationHTTPError):
    """401 -- the API key was refused, so retrying will not help.

    It is invalid or has expired: create a new key in Admin UI at General > API
    Keys and call ``client.authenticate(...)`` with it. A key is also refused
    while its owner may not use API keys, which only an administrator can change.
    """


class PermissionDeniedError(FoundationHTTPError):
    """403 -- authenticated, but this user may not see or change the resource."""


class NotFoundError(FoundationHTTPError):
    """404 -- no such deal, layer, loss set or route."""


class ValidationError(FoundationHTTPError):
    """400 or 422 -- the server rejected the payload.

    Distinct from :class:`LossSetValidationError`, which the SDK raises locally
    before any request is sent.
    """


class ConflictError(FoundationHTTPError):
    """409 -- the resource changed underneath this request, or already exists."""


class RateLimitError(FoundationHTTPError):
    """429 -- too many requests."""


class ServerError(FoundationHTTPError):
    """5xx -- the platform failed to handle an otherwise valid request.

    A 503 says nothing about the API key: the platform cannot currently decide
    whether to accept it, for example while it cannot reach Microsoft. Keep the
    key and try again later.
    """


_STATUS_MAP: dict[int, type[FoundationHTTPError]] = {
    400: ValidationError,
    401: AuthenticationError,
    403: PermissionDeniedError,
    404: NotFoundError,
    409: ConflictError,
    422: ValidationError,
    429: RateLimitError,
}


def _sent_api_key(response: requests.Response) -> str | None:
    """The API key the failed request carried, if any."""
    if response.request is None:
        return None
    return response.request.headers.get(API_KEY_HEADER)


def _server_detail(response: requests.Response) -> str:
    """The server's body for the message: key masked first, then truncated.

    In that order because a key cut in two by the truncation would no longer
    match, and half of it would reach the message.
    """
    body = response.text.strip()
    key = _sent_api_key(response)
    if key:
        body = body.replace(key, shown_api_key(key))
    if not body:
        return ""
    if len(body) > _MAX_DETAIL:
        body = body[:_MAX_DETAIL] + "..."
    return f": {body}"


def _advice(response: requests.Response) -> str:
    """What to do about a refused key or a platform that cannot decide."""
    if response.status_code == 401:
        key = _sent_api_key(response)
        if not key:
            return (
                "\nNo API key was sent with this request. If this client has not "
                "authenticated, call client.authenticate() first."
            )
        return (
            f"\nThe API key {shown_api_key(key)} was refused, so retrying will not "
            "help. If it is invalid or has expired, create a new key in Admin UI at "
            "General > API Keys, and pass it to client.authenticate() or put it in "
            f"{API_KEY_ENV_VAR}. If it should still work, ask your Foundation "
            "administrator whether your account may use API keys."
        )
    if response.status_code == 503:
        return (
            "\nThis does not mean your API key is bad: Foundation cannot verify "
            "access right now. Keep the key and try again later; if this continues, "
            "contact your Foundation administrator."
        )
    return ""


def raise_for_status(response: requests.Response) -> None:
    """Raise the mapped :class:`FoundationHTTPError` for a failed response.

    requests' own ``raise_for_status`` reports only the status line and URL, so
    the server's explanation -- which is where Foundation puts its error code
    and message -- never reached the caller.
    """
    if response.ok:
        return

    status = response.status_code
    error_type = _STATUS_MAP.get(
        status, ServerError if status >= 500 else FoundationHTTPError
    )

    # Joined rather than interpolated: an absent reason would leave a double
    # space, and squeezing it afterwards would also re-indent the body this
    # function exists to surface.
    status_line = " ".join(filter(None, (str(status), response.reason)))
    raise error_type(
        f"{status_line} for {response.url}{_server_detail(response)}{_advice(response)}",
        response=response,
        request=response.request,
    )


class ExportError(FoundationError, RuntimeError):
    """A loss export could not be fetched.

    Keeps RuntimeError as a base: the accessors raised bare RuntimeError before
    0.12, and code written against it must keep working.
    """


class LossSetValidationError(FoundationError, ValueError):
    """Raised from LossGroup.add_yelt / add_elt when input fails validation
    (missing columns, unknown vendor/variant/etc., invalid sim_years, wrong
    DataFrame type). Raised synchronously — no network I/O has started yet."""


class ReadOnlyVersionError(FoundationError, RuntimeError):
    """Raised when code tries to modify a Program or Layer that was retrieved
    at a past version. A historical object exists only to be read: its edits
    could never be saved back, and a modified snapshot would silently change
    the numbers returned by layered_losses / ylt, which compute from the
    program document the SDK uploads."""


class AmbiguousNameError(FoundationError, LookupError):
    """A name that more than one thing on a deal or a layer has.

    Raised when two definitions -- custom fields, custom tables, premium or
    limit/attachment types, categories or external reference types -- give one
    object the same attribute name, and code reads or writes that name: by dot
    notation, or through an accessor whose argument matches more than one of
    them. The message names each one and the call that reaches it by itself.

    It is deliberately not an AttributeError: hasattr() and getattr() with a
    default would swallow that and answer as if the name did not exist.
    """


class LossGroupAttachError(FoundationError, RuntimeError):
    """Raised from LossGroup.upload() when all per-set uploads completed but
    the final POST /api/Programs/{id}/AttachLossGroup call failed. The
    partial_result attribute carries the populated LossGroupUploadResult so
    the caller can retry attach without re-uploading."""

    def __init__(self, message: str, partial_result: LossGroupUploadResult):
        super().__init__(message)
        self.partial_result = partial_result


class RollupError(FoundationError, RuntimeError):
    """A template run failed, was cancelled, or did not finish in time.

    The ``run`` attribute holds the RollupRun, whose ``jobs`` show each job's
    status and note; the run itself carries on after a timeout.
    """

    def __init__(self, message: str, run: RollupRun | None = None):
        super().__init__(message)
        self.run = run
