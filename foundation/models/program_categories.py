"""Program Categories - Dynamic category access for programs"""

from typing import TYPE_CHECKING, Any

from ._init_helpers import raise_if_private, raise_read_only
from ._name_owners import NameOwner, call, owners_named, raise_if_ambiguous

if TYPE_CHECKING:
    from ..ref_data import ReferenceDataCache

_OWNER = "program.categories"


class ProgramCategories:
    """
    Provides dynamic attribute access to program categories.

    Every active category is present, whether or not this deal assigns it, so a
    category the deal has left blank reads as None rather than raising. That
    mirrors the platform's UI, which lists every active category and leaves the
    unset ones empty.

    A category may hold more than one value -- "Modelling Status" is the usual
    one -- and dot access joins those with ", " exactly as the UI displays them.
    Use :meth:`get_values` for the values as a list.

    Two categories whose names give the same snake_case name ("Loss Trigger"
    and "loss-trigger") cannot be told apart by that name: dot access raises
    AmbiguousNameError, and :meth:`get_values` reaches each by its own name.

    Example:
        >>> program.categories.modelling_status
        'Standard, Valuation'
        >>> program.categories.get_values("modelling_status")
        ['Standard', 'Valuation']
        >>> program.categories.coverage_type      # active, but unset on this deal
        None
    """

    def __init__(
        self, program_categories: list[dict[str, Any]], ref_cache: "ReferenceDataCache"
    ):
        """
        Initialize program categories.

        Args:
            program_categories: List of programCategories from program data
            ref_cache: Reference data cache
        """
        #: snake_case name -> every category that has it, across the reference
        #: data, so a name means the same on every deal.
        self._owners: dict[str, list[NameOwner]] = ref_cache.category_owners()

        # Seed every active category, so one the deal leaves unset is still
        # reachable -- an AttributeError there is indistinguishable from a
        # category that does not exist, which is what made this cost a bug
        # report. Keyed by ID, so two categories sharing a name stay distinct.
        #: category ID -> its values, in payload order. A category with no
        #: value on this deal maps to an empty list.
        self._values: dict[Any, list[str]] = {
            category.id: [] for category in ref_cache.active_categories()
        }

        for prog_cat in program_categories:
            category_id = prog_cat.get("categoryId")
            category_detail_id = prog_cat.get("categoryDetailId")

            if not category_id:
                continue
            category = ref_cache.get_category(category_id)
            if not category:
                continue

            # A category the deal assigns but the platform has retired is not in
            # the seed, so it is added here rather than left unreachable.
            values = self._values.setdefault(category.id, [])

            if not category_detail_id:
                continue
            detail = ref_cache.get_category_detail(category_detail_id)
            if detail and detail.name:
                # Append: a multi-select category carries one row per value, and
                # assigning here dropped every value but the last until 0.13.
                values.append(detail.name)

        #: category ID -> its owner entry, read off the owners so the name a
        #: category is listed under is the one dot access checks.
        self._entries: dict[Any, tuple[str, NameOwner]] = {
            owner.id: (attribute, owner)
            for attribute, owners in self._owners.items()
            for owner in owners
            if owner.id in self._values
        }

    def get_values(self, name: str) -> list[str]:
        """
        Every value assigned to a category, as a list.

        Args:
            name: The category's name as it appears in Foundation, or its
                snake_case name

        Returns:
            The assigned values, in the order the deal document carried them.
            Empty when the category exists but this deal leaves it unset.

        Raises:
            AttributeError: If the category is not known at all
            AmbiguousNameError: If the name belongs to more than one category

        Example:
            >>> program.categories.get_values("modelling_status")
            ['Standard', 'Valuation']
        """
        category_id = self._category_id(
            name, call("get_values", name), owners_named(self._owners, name)
        )
        return list(self._values[category_id])

    def __getattr__(self, name: str) -> str | None:
        """
        Dynamic attribute access for categories.

        Args:
            name: Category name in snake_case

        Returns:
            The category's value, or None when this deal leaves it unset.
            Multiple values are joined with ", ", as the UI shows them; use
            get_values() for them as a list.

        Raises:
            AttributeError: If category not found
            AmbiguousNameError: If more than one category has the name
        """
        raise_if_private(self, name)
        category_id = self._category_id(name, name, self._owners.get(name, []))
        values = self._values[category_id]
        return ", ".join(values) if values else None

    def _category_id(self, name: str, written: str, owners: list[NameOwner]) -> Any:
        """The ID of the one category ``owners`` holds, if this deal has it.

        Args:
            name: The name the code gave
            written: What the code wrote after ``program.categories.``
            owners: The categories the name means

        Raises:
            AmbiguousNameError: If ``owners`` holds more than one category
            AttributeError: If it holds none this deal carries
        """
        raise_if_ambiguous(_OWNER, written, owners)
        if owners and owners[0].id in self._values:
            return owners[0].id
        raise AttributeError(
            f"'{self.__class__.__name__}' object has no attribute '{name}'"
        )

    def __setattr__(self, name: str, value: Any) -> None:
        """Refuse a write; categories are read-only through the SDK."""
        raise_read_only(self, name, value, "categories")

    def __dir__(self) -> list[str]:
        """
        Return list of available attributes for autocomplete.

        Returns:
            List of category names (snake_case)
        """
        return sorted({attribute for attribute, _ in self._entries.values()})

    def __repr__(self) -> str:
        """String representation."""
        return f"<ProgramCategories: {dir(self)}>"

    def describe(self) -> None:
        """
        Display a comprehensive overview of program categories.

        Shows every category this deal can carry, with its values.

        Example:
            >>> program.categories.describe()
        """
        print("=" * 80)
        print("PROGRAM CATEGORIES")
        print("=" * 80)

        if not self._values:
            print("\n(no categories assigned)")
            print("\n" + "=" * 80 + "\n")
            return

        print(f"\n{'Category':<40} {'Value':<40}")
        print(f"{'-' * 40} {'-' * 40}")

        rows = []
        for category_id, (attribute, owner) in self._entries.items():
            # A name more than one category has is not an attribute; show the
            # category by the name get_values() takes instead.
            label = attribute if len(self._owners[attribute]) < 2 else f'"{owner.name}"'
            rows.append((label, self._values[category_id]))

        for category_name, values in sorted(rows, key=lambda row: row[0]):
            value_str = ", ".join(values) if values else "(not set)"
            value_str = (
                value_str[:38] if len(value_str) <= 38 else value_str[:35] + "..."
            )
            print(f"{category_name:<40} {value_str:<40}")

        print("\nACCESS METHODS:")
        print("  • Dot notation: categories.<category_name>")
        print("  • Every value:  categories.get_values('<category_name>')")

        print("\n" + "=" * 80 + "\n")
