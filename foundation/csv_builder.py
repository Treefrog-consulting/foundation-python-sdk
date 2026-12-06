"""Build UTF-8 CSV bytes from a pandas or polars DataFrame after validating
and reordering against a canonical column list."""

from __future__ import annotations

import io
import sys
from collections.abc import Container, Iterable, Mapping, Sequence
from typing import Any

from .exceptions import LossSetValidationError
from .utils import require

ColumnSpec = str | Sequence[str]


def _normalize_spec(spec: ColumnSpec) -> list[str]:
    """Accept either a single canonical name or a list of aliases for one column.

    A str is itself a Sequence[str], so the isinstance check is what stops
    ``list("SimYear")`` from silently becoming seven single-character aliases.
    """
    if isinstance(spec, str):
        return [spec]
    aliases = [a for a in spec if a]
    if not aliases:
        raise LossSetValidationError("canonical column spec must not be empty")
    return list(aliases)


def _to_pandas(data: Any) -> Any:
    """Return ``data`` as a pandas DataFrame, whichever library produced it.

    Only the library the caller already used is imported. Importing both to run
    two isinstance checks made pandas and polars unavoidable for anyone who
    merely imported the package.
    """
    pandas = sys.modules.get("pandas")
    if pandas is not None and isinstance(data, pandas.DataFrame):
        return data

    polars = sys.modules.get("polars")
    if polars is not None and isinstance(data, polars.DataFrame):
        # to_pandas() needs pandas and pyarrow; name them rather than let the
        # ImportError surface from inside polars.
        require("pandas", "add_yelt/add_elt with a polars DataFrame")
        require("pyarrow", "add_yelt/add_elt with a polars DataFrame")
        return data.to_pandas()

    # A frame can only exist if its library is imported, so reaching here means
    # the value is not one.
    raise LossSetValidationError(
        f"data must be a pandas or polars DataFrame, got {type(data).__name__}"
    )


def match_columns(
    names: Iterable[str], columns: Iterable[Sequence[str]]
) -> tuple[dict[str, str], list[str]]:
    """Find each column among ``names``, ignoring case. A column is the list of
    its aliases, the first being its canonical name.

    Returns the name found for each column, by its canonical name and in the
    order of ``columns``, and a line for each column that two of ``names`` match
    and for each name that two columns match.
    """
    # Loss trims the header's names, so the SDK does too.
    folded = [(n, str(n).strip().casefold()) for n in names]
    found: dict[str, str] = {}
    duplicates: list[str] = []
    for aliases in columns:
        alias_fold = {a.casefold() for a in aliases}
        matches = [n for n, fold in folded if fold in alias_fold]
        if len(matches) > 1:
            duplicates.append(f"{aliases[0]} (matched: {matches})")
        elif matches:
            if claimed := [c for c, n in found.items() if n == matches[0]]:
                duplicates.append(
                    f"{matches[0]} (matches both {claimed[0]} and {aliases[0]})"
                )
            found[aliases[0]] = matches[0]
    return found, duplicates


def unmet_requirements(
    required: Iterable[Sequence[str]], found: Container[str]
) -> list[list[str]]:
    """Return each group of names of which ``found`` has none."""
    return [list(group) for group in required if not any(c in found for c in group)]


def describe_requirement(names: Sequence[str]) -> str:
    """Name a required column, or say ``one of A or B`` for a group of which
    one is needed."""
    return names[0] if len(names) == 1 else "one of " + " or ".join(names)


def build_csv(
    data: Any,
    columns: Iterable[ColumnSpec],
    required: Iterable[Sequence[str]],
    column_map: Mapping[str, str] | None = None,
) -> bytes:
    """Validate required columns, reorder / rename, and emit CSV bytes.

    - Accepts pandas or polars DataFrame.
    - Each entry in ``columns`` is either a canonical name (str) or a list of
      acceptable aliases for one column. The first alias is used as the output
      header. A column the DataFrame lacks is left out of the CSV.
    - Each entry in ``required`` lists canonical names of which the DataFrame
      needs at least one.
    - Column match is case-insensitive. Emitted header uses the canonical casing.
    - Duplicate columns under case-fold raise — there's no unambiguous source —
      and so does a DataFrame column that two columns' aliases match.
    - Optional column_map renames source columns before matching.
    """
    column_aliases = [_normalize_spec(spec) for spec in columns]
    frame = _to_pandas(data)

    if column_map:
        unknown = [src for src in column_map if src not in frame.columns]
        if unknown:
            raise LossSetValidationError(
                f"column_map references columns not in the DataFrame: {unknown}"
            )
        frame = frame.rename(columns=dict(column_map))

    source_by_canonical, duplicates = match_columns(frame.columns, column_aliases)

    if missing := unmet_requirements(required, source_by_canonical):
        aliases_by_canonical = {aliases[0]: aliases for aliases in column_aliases}
        formatted = [
            describe_requirement(
                [_describe_column(aliases_by_canonical[c]) for c in group]
            )
            for group in missing
        ]
        raise LossSetValidationError(f"missing required columns: {formatted}")
    if duplicates:
        raise LossSetValidationError(
            f"duplicate columns (ambiguous case-insensitive match): {duplicates}"
        )

    buf = io.StringIO()
    frame.to_csv(
        buf,
        columns=list(source_by_canonical.values()),
        header=list(source_by_canonical),
        index=False,
        lineterminator="\n",
    )
    return buf.getvalue().encode("utf-8")


def _describe_column(aliases: Sequence[str]) -> str:
    """A column's canonical name, with its aliases when it has more than one."""
    return (
        aliases[0] if len(aliases) == 1 else f"{aliases[0]} (aliases: {list(aliases)})"
    )
