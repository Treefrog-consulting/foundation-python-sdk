"""The columns the Loss module reads from a YELT and an ELT, as ``GET
/api/LossFileColumns/{fileType}`` answers for each: every column with the
setting that lists its header names, those names and the requirement the column
meets. A file needs at least one column of each requirement; a column with no
requirement is optional. Used to check a DataFrame and to write the CSV of a
loss-set upload; the first name of a column heads it in the CSV.
"""

from __future__ import annotations

import warnings
from collections.abc import Iterable

from .csv_builder import describe_requirement, match_columns, unmet_requirements
from .enums import LossType


def columns_path(loss_type: LossType | str) -> str:
    """The Loss module route that answers a loss type's columns."""
    return f"/api/LossFileColumns/{LossType(loss_type).upper()}"


class SysConfigCache:
    def __init__(self, file_types: Iterable[dict]):
        by_type = {t["fileType"]: t["columns"] for t in file_types}
        #: Each loss type's columns, or None when Foundation sent none for it.
        self._columns: dict[LossType, list[dict] | None] = {
            loss_type: by_type.get(loss_type.upper()) for loss_type in LossType
        }

        for loss_type in LossType:
            if reason := self._not_loaded(loss_type):
                warnings.warn(
                    f"SysConfig for {loss_type.upper()} not loaded; {reason}; "
                    f"add_{loss_type}() will raise until it is.",
                    stacklevel=2,
                )

    def is_loaded_for(self, loss_type: LossType | str) -> bool:
        return self._not_loaded(loss_type) is None

    def yelt_columns(self) -> list[str]:
        return [aliases[0] for aliases in self.columns_for(LossType.YELT)]

    def elt_columns(self) -> list[str]:
        return [aliases[0] for aliases in self.columns_for(LossType.ELT)]

    def columns_for(self, loss_type: LossType | str) -> list[list[str]]:
        """Return the names of each column Loss reads that the instance names,
        in CSV order; the first name is the output header."""
        return [list(c["names"]) for c in self._columns_of(loss_type) if c["names"]]

    def required_for(self, loss_type: LossType | str) -> list[list[str]]:
        """Return the columns Loss requires, by output header: each entry lists
        the columns of which a file needs at least one.

        Raises:
            RuntimeError: If Foundation sent no columns for the loss type, or the
                instance names no column of a requirement.
        """
        if reason := self._not_loaded(loss_type):
            raise RuntimeError(
                f"SysConfig for {LossType(loss_type).upper()} not loaded; {reason}"
            )
        return [
            [c["names"][0] for c in group if c["names"]]
            for group in self._requirements(loss_type)
        ]

    def missing_keys(self, loss_type: LossType | str) -> list[str]:
        """Return the settings of required columns the instance names none of."""
        named = {c["setting"] for c in self._columns_of(loss_type) if c["names"]}
        settings = [[c["setting"] for c in g] for g in self._requirements(loss_type)]
        return [s for group in unmet_requirements(settings, named) for s in group]

    def missing_columns(
        self, loss_type: LossType | str, user_columns: Iterable[str]
    ) -> list[str]:
        """Return the required columns ``user_columns`` lacks; a group of which
        one is needed reads ``"one of StdDevI or StdDevC"``."""
        matched, _ = match_columns(user_columns, self.columns_for(loss_type))
        return [
            describe_requirement(group)
            for group in unmet_requirements(self.required_for(loss_type), matched)
        ]

    def duplicate_columns(
        self, loss_type: LossType | str, user_columns: Iterable[str]
    ) -> list[str]:
        """Return a line for each column that two of ``user_columns`` match,
        ignoring case, and for each of ``user_columns`` two columns match."""
        return match_columns(user_columns, self.columns_for(loss_type))[1]

    def _columns_of(self, loss_type: LossType | str) -> list[dict]:
        return self._columns[LossType(loss_type)] or []

    def _requirements(self, loss_type: LossType | str) -> list[list[dict]]:
        """The columns of each requirement, in the order the columns come."""
        groups: dict[str, list[dict]] = {}
        for column in self._columns_of(loss_type):
            if requirement := column["requirement"]:
                groups.setdefault(requirement, []).append(column)
        return list(groups.values())

    def _not_loaded(self, loss_type: LossType | str) -> str | None:
        """Why the loss type cannot be uploaded, or None when it can."""
        if self._columns[LossType(loss_type)] is None:
            return f"Foundation sent no columns for it from {columns_path(loss_type)}"
        if missing := self.missing_keys(loss_type):
            return f"missing keys: {missing}"
        return None
