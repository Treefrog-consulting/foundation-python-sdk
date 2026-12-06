"""Result value classes returned by LossGroup.upload()."""

from __future__ import annotations

from dataclasses import InitVar, dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from .foundation_client import FoundationClient

LossSetStatus = Literal["success", "error", "timeout"]

#: What a result holds in place of a client when it was given none: built by
#: hand, or copied by dataclasses.replace() without _client.
_NOT_GIVEN: Any = object()


@dataclass
class LossSetResult:
    name: str
    status: LossSetStatus
    loss_set_id: int | None = None
    file_guid: str | None = None
    row_count: int | None = None
    status_message: str | None = None
    #: The client that reads the import log's link, or None for a loss set
    #: whose import did not end. Not a field, so asdict() leaves it out.
    _client: InitVar[FoundationClient | None] = _NOT_GIVEN

    def __post_init__(self, _client: FoundationClient | None) -> None:
        self._log_client = _client

    @cached_property
    def log_file_url(self) -> str | None:
        """A link to Loss's import log, which lists each row it skipped or warns
        about and why; None when the log is empty, and for a loss set whose
        import did not end. Valid for an hour by default.

        Read from Foundation the first time it is read, and kept once read; on
        an error nothing is kept, so reading it again asks again. It is not in
        asdict() or repr().

        Raises:
            FoundationHTTPError: If Foundation cannot say whether the log
                exists (ServerError when S3 does not answer).
            requests.RequestException: If Foundation cannot be reached.
            RuntimeError: If the result was not made by upload(), such as a copy
                dataclasses.replace() made without _client.
        """
        if self._log_client is _NOT_GIVEN:
            raise RuntimeError(
                f"Loss set {self.name!r}: this LossSetResult has no client to read "
                "its import log with. Only a result upload() returned has one, "
                "not one built by hand or copied with dataclasses.replace()."
            )
        if self._log_client is None:
            return None
        return self._log_client._fetch(
            "loss", f"/api/LossSets/{self.file_guid}/LogFileUrl"
        )["url"]


@dataclass
class LossGroupUploadResult:
    loss_set_group_id: int
    loss_sets: list[LossSetResult] = field(default_factory=list)
    program_loss_group_id: int | None = None  # None until attach succeeds
    program_version_id: int | None = None

    @property
    def successes(self) -> list[LossSetResult]:
        return [r for r in self.loss_sets if r.status == "success"]

    @property
    def errors(self) -> list[LossSetResult]:
        return [r for r in self.loss_sets if r.status == "error"]

    @property
    def timeouts(self) -> list[LossSetResult]:
        return [r for r in self.loss_sets if r.status == "timeout"]
