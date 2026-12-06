"""Custom table wrapper that provides pandas integration."""

from __future__ import annotations

import copy
from collections.abc import Sequence
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from ..exceptions import AmbiguousNameError
from ..utils import require

if TYPE_CHECKING:
    import pandas as pd  # pragma: no cover - for type checking only
    import polars as pl

    from ..ref_data import ReferenceDataCache
    from .layer import Layer
    from .program import Program


def refuse_shared_column_names(
    ref_cache: ReferenceDataCache, table_id: int | None, table_name: str
) -> None:
    """Refuse a table two of whose columns have the same name.

    A row holds one value per column name, so one of the two columns' values
    would be lost on a read and land in the wrong column on a write.

    Raises:
        AmbiguousNameError: If two columns share a name
    """
    ids_by_name: dict[str, list[Any]] = {}
    for column in ref_cache.get_custom_table_columns(table_id):
        ids_by_name.setdefault(column.get("name"), []).append(column.get("id"))
    for name, ids in ids_by_name.items():
        if len(ids) > 1:
            raise AmbiguousNameError(
                f'The custom table "{table_name}" has {len(ids)} columns named '
                f'"{name}" (IDs {", ".join(str(i) for i in ids)}), and a row holds '
                "one value per column name. Rename one of them in Foundation to "
                "read or write the table."
            )


def _align_frame(frame: pd.DataFrame, column_names: Sequence[str]) -> pd.DataFrame:
    """Align columns to match the table definition."""
    if not column_names:
        return frame

    if frame.empty:
        pd = require("pandas", "this table")
        return pd.DataFrame(columns=column_names)

    return frame.reindex(columns=column_names)


def _rows_to_pandas(
    rows: list[dict[str, Any]] | None, column_names: Sequence[str]
) -> pd.DataFrame:
    """Build a DataFrame from raw rows, aligned to the declared columns."""
    pd = require("pandas", "as_pandas")
    return _align_frame(pd.DataFrame(rows), column_names)


def _frame_to_rows(frame: pd.DataFrame) -> list[dict[str, Any]]:
    """Convert a DataFrame into list-of-dict records with None for missing values."""
    if frame.empty:
        return []
    pd = require("pandas", "this table")
    sanitized = frame.where(pd.notna(frame), None)
    return sanitized.to_dict(orient="records")


def _rows_to_polars(
    rows: list[dict[str, Any]], column_names: Sequence[str]
) -> pl.DataFrame:
    """Build a Polars DataFrame from rows, with the declared columns in order.

    Date columns come back as datetimes: a column can hold both date and
    datetime values, which polars cannot mix.

    Raises:
        ImportError: If polars is not installed.
    """
    pl = require("polars", "as_polars")

    if not rows:
        if column_names:
            return pl.DataFrame(schema={c: pl.Null for c in column_names})
        return pl.DataFrame()

    # datetime is a subclass of date, so compare the exact type.
    normalized = [
        {
            # A date-only cell widened so polars can hold one column
            # type; naive on purpose, the server stored no time.
            key: datetime(value.year, value.month, value.day)  # noqa: DTZ001
            if type(value) is date
            else value
            for key, value in row.items()
        }
        for row in rows
    ]
    frame = pl.DataFrame(normalized, infer_schema_length=None)

    # A column whose valueType the SDK cannot map is absent from the rows
    # but still declared, so add it back as null rather than raising.
    if column_names:
        frame = frame.select(
            [
                pl.col(c) if c in frame.columns else pl.lit(None).alias(c)
                for c in column_names
            ]
        )
    return frame


class CustomTable:
    """Wrapper around custom table data with lazy pandas DataFrame support."""

    def __init__(
        self,
        owner: Program | Layer,
        ref_cache: ReferenceDataCache,
        table_id: int | None,
        snake_name: str,
        original_name: str,
        column_names: Sequence[str],
        initial_rows: list[dict[str, Any]] | None = None,
    ) -> None:
        self._owner = owner
        self._ref_cache = ref_cache
        self._table_id = table_id
        self._snake_name = snake_name
        self._original_name = original_name
        self._column_names = list(column_names)
        self._rows: list[dict[str, Any]] = copy.deepcopy(initial_rows or [])
        self._frame: pd.DataFrame | None = None

    @property
    def name(self) -> str:
        """Original table name as defined in Foundation."""
        return self._original_name

    @property
    def snake_case_name(self) -> str:
        """Snake_case name for attribute access."""
        return self._snake_name

    @property
    def columns(self) -> list[str]:
        """Column names defined for the table."""
        return list(self._column_names)

    @property
    def row_count(self) -> int:
        """Number of rows currently stored."""
        if self._frame is not None:
            return len(self._frame)
        return len(self._rows)

    def __bool__(self) -> bool:
        """Truthiness reflects whether the table has any rows."""
        return self.row_count > 0

    def as_pandas(self) -> pd.DataFrame:
        """
        Return the table as a pandas DataFrame.

        The DataFrame is created once and cached. Subsequent calls return the
        same DataFrame instance, so in-place edits persist.

        On a program or layer read at a past version there is nothing to edit
        into, so each call returns a fresh copy instead.

        Raises:
            AmbiguousNameError: If two of the table's columns share a name
        """
        refuse_shared_column_names(self._ref_cache, self._table_id, self._original_name)
        if self._frame is None:
            self._frame = _rows_to_pandas(self._rows, self._column_names)
        if self._owner.is_versioned:
            return self._frame.copy()
        self._owner._mark_custom_table_modified(self._snake_name)
        return self._frame

    def as_polars(self) -> pl.DataFrame:
        """Return the table as a Polars DataFrame.

        Columns are the table's declared columns, in declared order. A new
        DataFrame is built on every call, so edits never leak between callers.
        Once as_pandas() has been called its cached frame becomes the source, so
        in-place pandas edits are reflected here.

        Date columns come back as datetimes: a column can hold both date and
        datetime values, which polars cannot mix.

        Raises:
            ImportError: If polars is not installed.
            AmbiguousNameError: If two of the table's columns share a name
        """
        refuse_shared_column_names(self._ref_cache, self._table_id, self._original_name)
        rows = (
            _frame_to_rows(self._frame)
            if self._frame is not None
            else (self._rows or [])
        )
        return _rows_to_polars(rows, self._column_names)

    def set_data(self, value: pd.DataFrame | list[dict[str, Any]]) -> None:
        """
        Replace table contents with the provided value.

        Args:
            value: DataFrame or list of dictionaries containing the new rows.

        Raises:
            AmbiguousNameError: If two of the table's columns share a name
        """
        self._owner._require_writable(f"replace custom table '{self._original_name}'")
        refuse_shared_column_names(self._ref_cache, self._table_id, self._original_name)
        pd = require("pandas", "set_data")
        if isinstance(value, pd.DataFrame):
            frame = value.copy(deep=False)
        else:
            frame = pd.DataFrame(value or [])

        frame = _align_frame(frame, self._column_names)
        self._frame = frame
        self._rows = _frame_to_rows(frame)
        self._owner._mark_custom_table_modified(self._snake_name)

    def load_initial_rows(self, rows: list[dict[str, Any]]) -> None:
        """Populate the table with initial rows (used during construction)."""
        if not rows:
            return
        self._owner._require_writable(
            f"add rows to custom table '{self._original_name}'"
        )
        self._rows.extend(copy.deepcopy(rows))
        # Reset cached frame if present so it reflects new data.
        self._frame = None

    def to_records(self) -> list[dict[str, Any]]:
        """Return table data as a list of dictionaries.

        Raises:
            AmbiguousNameError: If two of the table's columns share a name
        """
        refuse_shared_column_names(self._ref_cache, self._table_id, self._original_name)
        if self._frame is not None:
            self._rows = _frame_to_rows(self._frame)
        return copy.deepcopy(self._rows)

    def describe(self) -> None:
        """Display a summary of this custom table.

        Example:
            >>> program.claims_history.describe()
        """
        print("=" * 60)
        print(f"CUSTOM TABLE: {self._original_name}")
        print("=" * 60)
        print(f"  Snake name:  {self._snake_name}")
        print(f"  Rows:        {self.row_count}")
        print(f"  Columns:     {self._column_names}")
        print()
        print("METHODS:")
        print("  as_pandas()    -> pandas.DataFrame")
        print("  set_data(data) -> None")
        print("  to_records()   -> list[dict]")
        print("=" * 60)
        print()

    def __repr__(self) -> str:
        return (
            f"CustomTable(name={self._original_name!r}, "
            f"rows={self.row_count}, columns={self._column_names})"
        )
