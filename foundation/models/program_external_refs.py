"""Program External References - Access to program external system references"""

from typing import TYPE_CHECKING, Any

from ..exceptions import AmbiguousNameError
from ..utils import camel_to_snake
from ._init_helpers import raise_if_private, raise_read_only
from ._name_owners import NameOwner, call, owners_named, raise_if_ambiguous

if TYPE_CHECKING:
    from ..ref_data import ReferenceDataCache

_OWNER = "program.external_refs"


def _unknown_type(described: str) -> AttributeError:
    """The error for an external reference type that does not exist."""
    return AttributeError(
        f"There is no external reference type {described}. client.external_ref_types "
        "lists them."
    )


class ExternalRef:
    """Represents a single external reference."""

    def __init__(self, ref_data: dict[str, Any], ref_cache: "ReferenceDataCache"):
        """
        Initialize external reference.

        Args:
            ref_data: External reference data
            ref_cache: Reference data cache
        """
        self._data = ref_data
        self._ref_cache = ref_cache

    @property
    def id(self) -> int | None:
        """External reference ID."""
        return self._data.get("id")

    @property
    def type_id(self) -> int | None:
        """External reference type ID."""
        return self._data.get("externalRefTypeId")

    @property
    def type_name(self) -> str | None:
        """External reference type name (enriched from reference data)."""
        type_id = self.type_id
        if type_id:
            ref_type = self._ref_cache.get_external_ref_type(type_id)
            if ref_type:
                return ref_type.name
        return None

    @property
    def value(self) -> str | None:
        """External reference value."""
        return self._data.get("value")

    def __repr__(self) -> str:
        """String representation."""
        return f"<ExternalRef: {self.type_name}={self.value}>"


class ProgramExternalRefs:
    """
    Provides access to program external references.

    Example:
        >>> # Access all external refs
        >>> for ref in program.external_refs:
        ...     print(f"{ref.type_name}: {ref.value}")

        >>> # Access by type name
        >>> program.external_refs.get_by_type("CRM Pro")
        'KGYALF'

        >>> # Dot-style access (snake_case)
        >>> program.external_refs.crm_pro
        'KGYALF'
        >>> program.external_refs.microsoft_dynamics_ax
        '934-646327'
    """

    def __init__(
        self, external_refs: list[dict[str, Any]], ref_cache: "ReferenceDataCache"
    ):
        """
        Initialize program external references.

        Args:
            external_refs: List of programExternalRefs from program data
            ref_cache: Reference data cache
        """
        self._ref_cache = ref_cache
        self._refs = [ExternalRef(ref, ref_cache) for ref in external_refs]
        #: snake_case name -> every external reference type that has it, across
        #: the reference data, so a name means the same on every deal.
        self._owners: dict[str, list[NameOwner]] = ref_cache.external_ref_type_owners()

        #: type ID -> the references this deal carries of that type. A deal can
        #: carry more than one of a type: nothing in the schema prevents it.
        self._refs_by_type: dict[Any, list[ExternalRef]] = {}
        for ref in self._refs:
            self._refs_by_type.setdefault(ref.type_id, []).append(ref)

    def get_by_type(self, type_name: str) -> str | None:
        """
        Get external reference value by type name.

        Args:
            type_name: External reference type name (e.g., "CRM Pro")

        Returns:
            External reference value, or None if the deal has no reference of
            the type

        Raises:
            AttributeError: If no external reference type has the name
            AmbiguousNameError: If more than one type has that name, or the
                deal carries more than one reference of the type
        """
        written = call("get_by_type", type_name)
        owners = owners_named(self._owners, type_name, snake_case=False)
        raise_if_ambiguous(_OWNER, written, owners)
        if not owners:
            raise _unknown_type(f'named "{type_name}"')
        return self._value(written, owners[0].id)

    def get_by_type_id(self, type_id: int) -> str | None:
        """
        Get external reference value by type ID.

        Args:
            type_id: External reference type ID

        Returns:
            External reference value, or None if the deal has no reference of
            the type

        Raises:
            AttributeError: If no external reference type has the ID and the
                deal carries no reference of it
            AmbiguousNameError: If the deal carries more than one reference of
                the type
        """
        if type_id not in self._refs_by_type and not (
            self._ref_cache.has_external_ref_type_id(type_id)
        ):
            raise _unknown_type(f"with the ID {type_id}")
        return self._value(call("get_by_type_id", type_id), type_id)

    def _value(self, written: str, type_id: Any) -> str | None:
        """The value of the deal's one reference of a type, or None if it has none.

        Raises:
            AmbiguousNameError: If the deal carries more than one
        """
        refs = self._refs_by_type.get(type_id, [])
        if len(refs) > 1:
            type_name = refs[0].type_name
            named = (
                f'the type "{type_name}"'
                if type_name
                else "a type unknown to reference data"
            )
            raise AmbiguousNameError(
                f"{_OWNER}.{written} is ambiguous: this deal carries {len(refs)} "
                f"external references of {named} (ID {type_id}). Iterate {_OWNER} "
                "to read each one."
            )
        return refs[0].value if refs else None

    def __iter__(self):
        """Iterate over external references."""
        return iter(self._refs)

    def __len__(self) -> int:
        """Number of external references."""
        return len(self._refs)

    def __getattr__(self, name: str) -> str | None:
        """
        Dynamic attribute access for external references.

        Args:
            name: External ref type name in snake_case

        Returns:
            External reference value, or None if not found

        Raises:
            AttributeError: If external reference not found
            AmbiguousNameError: If more than one type has the name, or the deal
                carries more than one reference of the type
        """
        raise_if_private(self, name)
        owners = self._owners.get(name, [])
        raise_if_ambiguous(_OWNER, name, owners)

        if owners and owners[0].id in self._refs_by_type:
            return self._value(name, owners[0].id)

        raise AttributeError(
            f"'{self.__class__.__name__}' object has no attribute '{name}'"
        )

    def __setattr__(self, name: str, value: Any) -> None:
        """Refuse a write; external references are read-only through the SDK."""
        raise_read_only(self, name, value, "external references")

    def __dir__(self) -> list[str]:
        """
        Return list of available attributes for autocomplete.

        Returns:
            List of external ref type names (snake_case)
        """
        attrs = set(super().__dir__())
        attrs.update(
            attribute
            for attribute, owners in self._owners.items()
            if any(owner.id in self._refs_by_type for owner in owners)
        )
        return sorted(attrs)

    def __repr__(self) -> str:
        """String representation."""
        types = [ref.type_name for ref in self._refs]
        return f"<ProgramExternalRefs: {types}>"

    def describe(self) -> None:
        """
        Display a comprehensive overview of external references.

        Shows all external system references with their types and values.

        Example:
            >>> program.external_refs.describe()
        """
        print("=" * 80)
        print("EXTERNAL REFERENCES")
        print("=" * 80)

        if not self._refs:
            print("\n(no external references)")
            print("\n" + "=" * 80 + "\n")
            return

        print(f"\n{'System Type':<35} {'Snake Case Access':<25} {'Value':<20}")
        print(f"{'-' * 35} {'-' * 25} {'-' * 20}")

        for ref in self._refs:
            type_name = ref.type_name or "(unknown)"
            snake_name = camel_to_snake(ref.type_name) if ref.type_name else ""
            if len(self._owners.get(snake_name, [])) > 1:
                # Another type has this name too, so dot notation refuses it.
                snake_name = "(ambiguous)"
            value = ref.value or ""
            value_str = value[:18] if len(value) <= 18 else value[:15] + "..."
            print(f"{type_name:<35} {snake_name:<25} {value_str:<20}")

        print("\nACCESS METHODS:")
        print("  • Dot notation: external_refs.<snake_case_name>")
        print("  • By type name: external_refs.get_by_type('Type Name')")
        print("  • By type ID: external_refs.get_by_type_id(id)")
        print("  • Iterate: for ref in external_refs: ...")

        print("\n" + "=" * 80 + "\n")
