"""Reference Data Cache for Foundation Platform API"""

from collections import Counter
from collections.abc import Callable
from typing import Any

from .models._name_owners import NameOwner
from .models._reference_tables import (
    CLIENTS,
    COMMON,
    DEAL,
    IDENTITY,
    LOSS,
    REFERENCE_TABLES,
)
from .models.base import BaseModel
from .models.broker import Broker
from .models.broker_office import BrokerOffice
from .models.category import Category
from .models.category_detail import CategoryDetail
from .models.client import Client
from .models.currency import Currency
from .models.custom_field import CustomField
from .models.custom_table_definition import CustomTableDefinition
from .models.event_set import EventSet
from .models.external_ref_type import ExternalRefType
from .models.layer_limit_attach_type import LayerLimitAttachType
from .models.layer_order_term_type import LayerOrderTermType
from .models.layer_premium_type import LayerPremiumType
from .models.layer_status import LayerStatus
from .models.participant import Participant
from .models.participant_status import ParticipantStatus
from .models.peril import Peril
from .models.perspective import Perspective
from .models.reference_table import ReferenceTable
from .models.region import Region
from .models.reinst_prem_base import ReinstPremBase
from .models.role import Role
from .models.unit_of_measure import UnitOfMeasure
from .models.user import User
from .models.variant import Variant
from .models.vendor import Vendor
from .utils import (
    camel_to_snake,
    parse_datetime_string,
    ref_values,
)

#: Which definition levels a Program (1) or a Layer (2) carries, mirroring the
#: server's CustomFieldLevel enum: ProgramAndLayer (3) belongs to both, and
#: LayerAndEcon (4) to the layer. Ylt (5) reaches neither.
_DEFINITION_LEVELS = {
    1: frozenset({1, 3}),
    2: frozenset({2, 3, 4}),
}

#: The levels this release knows how to place. A definition carrying anything
#: else -- a level the platform adds later, or none at all -- is offered to
#: both objects rather than dropped: over-reporting a field is recoverable,
#: silently losing the value a deal stores for it is not.
_KNOWN_DEFINITION_LEVELS = frozenset({1, 2, 3, 4, 5})


def _named_owners(
    rows: dict[Any, dict[str, Any]], kind: str, by_name: str, by_id: str | None = None
) -> dict[str, list[NameOwner]]:
    """Attribute name -> owners, for definitions a call reaches by their own name.

    An owner's call is ``by_name(name)`` when no other definition has that
    exact name, else ``by_id(id)``, else none.
    """
    ordered = sorted((row_id, row.get("name") or "") for row_id, row in rows.items())
    names = Counter(name for _, name in ordered)
    owners: dict[str, list[NameOwner]] = {}
    for row_id, name in ordered:
        if names[name] == 1:
            owner = NameOwner(kind, name, row_id, by_name, name)
        else:
            owner = NameOwner(kind, name, row_id, by_id, row_id)
        owners.setdefault(camel_to_snake(name), []).append(owner)
    return owners


def _snake_owners(
    rows: dict[Any, dict[str, Any]],
    kind: str,
    accessors: dict[str, str],
    argument_is_name: bool,
) -> dict[str, list[NameOwner]]:
    """Attribute name -> owners, for definitions a call reaches by snake_case name.

    Each definition gives its snake_case name plus each suffix in
    ``accessors``, which maps the suffix to the method that reads that
    attribute. The method is given the definition's own name when
    ``argument_is_name``, else the attribute. Two definitions that share a
    snake_case name share every attribute, so no call can tell them apart and
    their owners carry none.
    """
    ordered = sorted((row_id, row.get("name") or "") for row_id, row in rows.items())
    snakes = Counter(camel_to_snake(name) for _, name in ordered)
    owners: dict[str, list[NameOwner]] = {}
    for row_id, name in ordered:
        snake = camel_to_snake(name)
        for suffix, method in accessors.items():
            attribute = snake + suffix
            owners.setdefault(attribute, []).append(
                NameOwner(
                    kind,
                    name,
                    row_id,
                    method if snakes[snake] == 1 else None,
                    name if argument_is_name else attribute,
                )
            )
    return owners


class ReferenceDataCache:
    """Cache for reference data from the Foundation Platform API."""

    def __init__(
        self,
        deal_ref_data: dict[str, Any],
        clients_data: list[dict[str, Any]],
        common_ref_data: dict[str, Any],
        accessible_objects_data: dict[str, Any] | None = None,
        loss_ref_data: dict[str, Any] | None = None,
        roles_data: list[dict[str, Any]] | None = None,
        users_data: list[dict[str, Any]] | None = None,
    ):
        """
        Initialize the reference data cache.

        Args:
            deal_ref_data: Reference data from Deal Module /api/ref endpoint
            clients_data: Client data from /api/clients endpoint
            common_ref_data: Reference data from Common Module /api/ref endpoint
            accessible_objects_data: Accessible object definitions and values for lookup field resolution
            loss_ref_data: Reference data from Loss Module /api/ref endpoint
            roles_data: Roles from the Identity Module /api/Roles endpoint
            users_data: Users from the Identity Module /api/Users endpoint
        """
        self._deal_ref = deal_ref_data or {}
        self._common_ref = common_ref_data or {}
        self._loss_ref = loss_ref_data or {}

        # code/name lookup indexes, built per table on first lookup and keyed
        # by the identity of that table's by-ID dict
        self._string_indexes: dict[int, dict[str, dict[str, Any]]] = {}
        # by-ID indexes, built per table on first lookup and held for the
        # session, so a table's index keeps one identity
        self._by_id_indexes: dict[str, dict[Any, dict[str, Any]]] = {}

        # Clients, roles and users arrive from their own endpoints; wrap each in
        # the /api/ref envelope shape so every reference table reads through one
        # path.
        self._payloads = {
            DEAL: self._deal_ref,
            COMMON: self._common_ref,
            LOSS: self._loss_ref,
            CLIENTS: {"clients": {"values": clients_data or []}},
            IDENTITY: {
                "roles": {"values": roles_data or []},
                "users": {"values": users_data or []},
            },
        }

        # Read off the cache directly by Layer and by the custom-table walk in
        # _init_helpers, so these three keep an attribute of their own.
        self._custom_tables = self._by_id("custom_table_definitions")
        self._layer_limit_attach_types = self._by_id("layer_limit_attach_types")
        self._layer_premium_types = self._by_id("layer_premium_types")

        self._custom_table_columns = ref_values(
            self._deal_ref, "customTableColumnDefinitions"
        )

        # Index model view details for model ID lookup by model view ID
        self._model_view_details = ref_values(self._common_ref, "modelViewDetail")
        self._model_ids_by_view_id = self._build_model_ids_by_view_id(
            self._model_view_details
        )

        # Build lookup maps for accessible objects (lookup field resolution)
        self._lookup_maps: dict[int, dict[Any, str]] = {}
        self._reverse_lookup_maps: dict[int, dict[str, Any]] = {}
        self._accessible_objects: dict[int, dict[str, Any]] = {}
        self._build_lookup_maps(accessible_objects_data or {})

        # Reference tables are built on first access and kept for the session.
        self._ref_tables: dict[str, ReferenceTable] = {}
        self._owner_maps: dict[tuple, dict[str, list[NameOwner]]] = {}
        self._custom_field_definitions: dict[int, dict[Any, dict[str, Any]]] = {}
        self._custom_table_columns_by_table: dict[Any, list[dict[str, Any]]] | None = (
            None
        )

    def reference_table(self, name: str) -> ReferenceTable:
        """
        Get a reference table by its SDK property name.

        Args:
            name: Property name, e.g. "brokers" (see _reference_tables.py)

        Returns:
            ReferenceTable holding the active rows for that table

        Raises:
            KeyError: If the name is not a known reference table
        """
        cached = self._ref_tables.get(name)
        if cached is not None:
            return cached

        entry = REFERENCE_TABLES.get(name)
        if entry is None:
            raise KeyError(f"Unknown reference table '{name}'")
        source, payload_key, model_cls = entry
        rows = ref_values(self._payloads[source], payload_key)

        if model_cls is Region:
            # Region resolves its parent through the cache.
            def factory(row: dict[str, Any]) -> Any:
                return Region(row, self)
        else:
            factory = model_cls or BaseModel

        table = ReferenceTable(rows, factory, name)
        self._ref_tables[name] = table
        return table

    def _by_id(self, name: str) -> dict[Any, dict[str, Any]]:
        """A reference table's raw rows indexed by ID, built on first use.

        Held for the session: :meth:`_string_index` caches against the identity
        of this dict, so a table must always hand back the same one.

        Args:
            name: Property name, e.g. "brokers" (see _reference_tables.py)
        """
        indexed = self._by_id_indexes.get(name)
        if indexed is None:
            source, payload_key, _ = REFERENCE_TABLES[name]
            indexed = self._index_values(
                ref_values(self._payloads[source], payload_key)
            )
            self._by_id_indexes[name] = indexed
        return indexed

    @staticmethod
    def _build_model_ids_by_view_id(
        model_view_details: list[dict[str, Any]],
    ) -> dict[int, list[int]]:
        """Build a mapping from model view ID to list of model IDs."""
        result: dict[int, list[int]] = {}
        for detail in model_view_details:
            view_id = detail.get("modelViewId")
            model_id = detail.get("modelId")
            if view_id is not None and model_id is not None:
                if view_id not in result:
                    result[view_id] = []
                result[view_id].append(model_id)
        return result

    def _build_lookup_maps(self, accessible_objects_data: dict[str, Any]) -> None:
        """Build forward and reverse lookup maps from accessible objects data.

        Forward maps resolve raw lookup IDs to display labels (for reading).
        Reverse maps resolve display labels back to raw IDs (for saving).

        Args:
            accessible_objects_data: Dict with 'definitions' and 'values' keys
                from _load_accessible_objects().
        """
        definitions = accessible_objects_data.get("definitions", [])
        values_list = accessible_objects_data.get("values", [])

        # Index definitions by ID
        for ao in definitions:
            ao_id = ao.get("id")
            if ao_id is not None:
                self._accessible_objects[ao_id] = ao

        # Build lookup maps from BulkSelection values
        for value_result in values_list:
            ao_id = value_result.get("accessibleObjectId")
            if ao_id is None:
                continue

            ao_def = self._accessible_objects.get(ao_id)
            if ao_def is None:
                continue

            pk_field = ao_def.get("internalFieldPKName")
            display_field = ao_def.get("internalFieldDisplayName")
            if not pk_field or not display_field:
                continue

            # The API lowercases the first letter of field names in the
            # response, mirroring the .NET LowercaseFirstLetter utility
            # AccessibleObjectsController serialises them through.
            pk_key = pk_field[0].lower() + pk_field[1:]
            display_key = display_field[0].lower() + display_field[1:]

            forward: dict[Any, str] = {}
            reverse: dict[str, Any] = {}

            for item in value_result.get("accessibleObjectValues", []):
                pk_value = item.get(pk_key)
                display_value = item.get(display_key)
                if pk_value is not None and display_value is not None:
                    forward[pk_value] = display_value
                    reverse[display_value] = pk_value

            self._lookup_maps[ao_id] = forward
            self._reverse_lookup_maps[ao_id] = reverse

    def resolve_lookup_value(self, accessible_object_id: int, raw_value: Any) -> Any:
        """Resolve a raw lookup ID to its display label.

        The custom table stores lookup values as strings (LookupValue1-10 are
        string columns in the DB), but accessible object PK values may be
        integers. This method tries the raw value first, then attempts numeric
        conversion to handle the type mismatch.

        Args:
            accessible_object_id: The accessible object ID for the lookup column.
            raw_value: The raw lookup value (string from the custom table row).

        Returns:
            The display label if found, otherwise the original raw_value.
        """
        forward_map = self._lookup_maps.get(accessible_object_id)
        if forward_map is None:
            return raw_value
        # Try direct lookup first
        result = forward_map.get(raw_value)
        if result is not None:
            return result
        # LookupValue columns are strings in the DB, but PK keys in the
        # forward map may be integers. Try numeric conversion.
        if isinstance(raw_value, str):
            try:
                numeric = int(raw_value)
            except (ValueError, TypeError):
                try:
                    numeric = float(raw_value)
                except (ValueError, TypeError):
                    return raw_value
            result = forward_map.get(numeric)
            if result is not None:
                return result
        return raw_value

    def reverse_lookup_value(
        self, accessible_object_id: int, display_value: Any
    ) -> Any:
        """Resolve a display label back to its raw lookup ID.

        Returns the PK value as a string since LookupValue columns in the
        custom table DB schema are string-typed.

        Args:
            accessible_object_id: The accessible object ID for the lookup column.
            display_value: The display label to reverse-resolve.

        Returns:
            The raw lookup ID (as string) if found, otherwise the original
            display_value (which allows passing raw IDs directly).
        """
        reverse_map = self._reverse_lookup_maps.get(accessible_object_id)
        if reverse_map is None:
            return display_value
        result = reverse_map.get(display_value)
        if result is not None:
            # LookupValue columns are strings in the DB, so convert back
            return str(result)
        return display_value

    def lookup_values(self, accessible_object_id: int) -> dict[Any, str] | None:
        """raw ID -> label for an accessible object; None if it is not loaded."""
        return self._lookup_maps.get(accessible_object_id)

    def add_lookup_objects(self, accessible_objects_data: dict[str, Any]) -> None:
        """Load more accessible objects, in the shape _build_lookup_maps takes."""
        self._build_lookup_maps(accessible_objects_data)

    def get_model_ids_by_view_id(self, model_view_id: int) -> list[int]:
        """Get list of model IDs for a given model view ID.

        Args:
            model_view_id: The model view ID to look up.

        Returns:
            List of model IDs associated with the model view, or empty list if not found.
        """
        return self._model_ids_by_view_id.get(model_view_id, [])

    def get_model_view_selection(self, model_view_id: int) -> list[int]:
        """The models a model view selects, as the Deal UI expands it.

        Model 0 comes first when the view includes unknown models: the platform
        keeps a loss row only when its model is in a run's list.

        Args:
            model_view_id: The model view ID to look up.

        Returns:
            A new list of model IDs, empty if the view is not found.
        """
        model_ids = list(self.get_model_ids_by_view_id(model_view_id))
        model_view = self._by_id("model_views").get(model_view_id)
        if model_view and model_view.get("includeUnknownModelFlag"):
            model_ids.insert(0, 0)
        return model_ids

    def _lookup(
        self,
        identifier: int | str | None,
        by_id: dict[Any, dict[str, Any]],
        model_cls: Callable[[dict[str, Any]], Any],
    ) -> Any | None:
        """Resolve a reference row by ID, code or name and wrap it in a model."""
        # bool is a subclass of int, so True would otherwise resolve row 1.
        if isinstance(identifier, bool):
            return None
        if isinstance(identifier, int):
            data = by_id.get(identifier)
        elif isinstance(identifier, str):
            # A string can be an ID as well as a name: Identity keys roles and
            # users by GUID. _index_values folds string keys, so the ID index is
            # tried first, and a GUID cannot collide with a name.
            folded = identifier.lower()
            by_name = self._string_index(by_id, model_cls)
            data = by_id.get(folded) or by_name.get(folded)
        else:
            return None
        return model_cls(data) if data else None

    def _string_index(
        self,
        by_id: dict[Any, dict[str, Any]],
        model_cls: Callable[[dict[str, Any]], Any],
    ) -> dict[str, dict[str, Any]]:
        """Return a case-insensitive name+code+email index for a reference table.

        Built on first lookup and kept. A row is reachable by its name, its code
        or its email. Code wins a collision, which preserves the code-keyed
        lookups that shipped before names were accepted (get_peril("EQ"),
        get_region("NA")).

        The name comes from the model rather than the payload: an Identity user
        record carries no ``name`` key and assembles one from its first and last,
        so indexing the raw field would leave every user unreachable by name.

        Cached against the identity of the by-ID dict rather than a hand-written
        key, so an index can never be served for the wrong table. Those dicts are
        built once by :meth:`_by_id` and held for the lifetime of this cache, so
        their ids are stable.
        """
        cached = self._string_indexes.get(id(by_id))
        if cached is None:
            rows = list(by_id.values())
            by_name = self._index_by_field(rows, "name")
            # Only a row carrying no "name" needs its model built: an Identity
            # user record has none and assembles one from its first and last.
            # Every other table answers from the raw key, as it always did.
            for row in rows:
                if row.get("name") is None:
                    name = getattr(model_cls(row), "name", None)
                    if isinstance(name, str) and name:
                        by_name[name.lower()] = row
            cached = {
                **by_name,
                **self._index_by_field(rows, "email"),
                **self._index_by_field(rows, "code"),
            }
            self._string_indexes[id(by_id)] = cached
        return cached

    @classmethod
    def _index_values(cls, values: list[dict[str, Any]]) -> dict[int, dict[str, Any]]:
        """Index a list of values by their ID (returns raw dicts for internal use).

        Rows without an ``id`` are skipped rather than raising.
        """
        return cls._index_by_field(values, "id")

    @staticmethod
    def _index_by_field(
        values: list[dict[str, Any]], field: str
    ) -> dict[str, dict[str, Any]]:
        """
        Index a list of values by a specific field (case-insensitive for strings).

        Args:
            values: List of dictionaries to index
            field: Field name to use as the key

        Returns:
            Dictionary indexed by the specified field (lowercase for strings)
        """
        result = {}
        for item in values:
            key = item.get(field)
            if key is not None:
                # Normalize string keys to lowercase for case-insensitive lookup
                if isinstance(key, str):
                    key = key.lower()
                result[key] = item
        return result

    def get_client(self, identifier: int | str) -> Client | None:
        """Get a client by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("clients"), Client)

    def get_broker(self, identifier: int | str) -> Broker | None:
        """Get broker by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("brokers"), Broker)

    def get_broker_office(self, identifier: int | str) -> BrokerOffice | None:
        """Get broker office by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("broker_offices"), BrokerOffice)

    def get_currency(self, identifier: int | str) -> Currency | None:
        """Get currency by ID, code or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("currencies"), Currency)

    def get_unit_of_measure(self, identifier: int | str) -> UnitOfMeasure | None:
        """Get a unit of measure by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("units_of_measure"), UnitOfMeasure)

    def get_layer_status(self, identifier: int | str) -> LayerStatus | None:
        """Get layer status by ID, code or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("layer_statuses"), LayerStatus)

    def get_layer_limit_attach_type(
        self, identifier: int | str
    ) -> LayerLimitAttachType | None:
        """Get layer limit/attach type by ID or name (case-insensitive)."""
        return self._lookup(
            identifier, self._layer_limit_attach_types, LayerLimitAttachType
        )

    def get_layer_premium_type(self, identifier: int | str) -> LayerPremiumType | None:
        """Get layer premium type by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._layer_premium_types, LayerPremiumType)

    def get_custom_field(self, identifier: int | str) -> CustomField | None:
        """Get custom field definition by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("custom_fields"), CustomField)

    def get_custom_table(self, identifier: int | str) -> CustomTableDefinition | None:
        """Get custom table definition by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._custom_tables, CustomTableDefinition)

    def get_participant(self, identifier: int | str) -> Participant | None:
        """
        Get participant by ID or name.

        Args:
            identifier: Either an integer ID or a string name

        Returns:
            Participant instance or None if not found

        Example:
            >>> participant = cache.get_participant(1)  # By ID
            >>> participant = cache.get_participant("Company X")  # By name
        """
        return self._lookup(identifier, self._by_id("participants"), Participant)

    def get_participant_status(self, identifier: int | str) -> ParticipantStatus | None:
        """Get participant status by ID or name (case-insensitive)."""
        return self._lookup(
            identifier, self._by_id("participant_statuses"), ParticipantStatus
        )

    def get_reinst_prem_base(self, identifier: int | str) -> ReinstPremBase | None:
        """Get reinstatement premium base by ID or name (case-insensitive)."""
        return self._lookup(
            identifier, self._by_id("reinst_prem_bases"), ReinstPremBase
        )

    def get_layer_order_term_type(
        self, identifier: int | str
    ) -> LayerOrderTermType | None:
        """Get layer order term type by ID or name (case-insensitive)."""
        return self._lookup(
            identifier, self._by_id("layer_order_term_types"), LayerOrderTermType
        )

    def get_category(self, identifier: int | str) -> Category | None:
        """Get category by ID, code or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("categories"), Category)

    def get_category_detail(self, identifier: int | str) -> CategoryDetail | None:
        """Get category detail by ID, code or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("category_details"), CategoryDetail)

    def active_categories(self) -> list[Category]:
        """Every category a deal can carry, in the platform's display order.

        A deal's Categories panel lists these whether or not the deal sets them,
        so ProgramCategories seeds itself from this rather than from the deal's
        own rows.
        """
        return self._active_in_display_order("categories")

    def category_owners(self) -> dict[str, list[NameOwner]]:
        """Attribute name -> every category ``program.categories`` gives it.

        Over every category the reference data holds, retired ones included, so
        a name means the same on every deal. Two categories can carry the same
        name, and two different names can snake_case alike ("Loss Trigger" and
        "loss-trigger"); such a name has two owners and is refused.
        """
        return self._owner_map(
            ("categories",),
            lambda: _named_owners(self._by_id("categories"), "category", "get_values"),
        )

    def external_ref_type_owners(self) -> dict[str, list[NameOwner]]:
        """Attribute name -> every external reference type ``program.external_refs`` gives it.

        Over every type the reference data holds, so a name means the same on
        every deal.
        """
        return self._owner_map(
            ("external_ref_types",),
            lambda: _named_owners(
                self._by_id("external_ref_types"),
                "external reference type",
                "get_by_type",
                "get_by_type_id",
            ),
        )

    def table_owners(
        self, data_level_ids: tuple[int, ...]
    ) -> dict[str, list[NameOwner]]:
        """Attribute name -> every custom table at these data levels that has it.

        Tables are held by snake_case name, so two that share one cannot be told
        apart even by their own names, and their owners carry no call.
        """
        return self._owner_map(
            ("tables", data_level_ids),
            lambda: _snake_owners(
                {
                    table_id: table_def
                    for table_id, table_def in self._custom_tables.items()
                    if table_def.get("dataLevelId") in data_level_ids
                },
                "custom table",
                {"": "get_custom_table"},
                argument_is_name=True,
            ),
        )

    def _owner_map(
        self, key: tuple, build: Callable[[], dict[str, list[NameOwner]]]
    ) -> dict[str, list[NameOwner]]:
        """An owner map, built on first use and held for the session.

        The definitions do not change under the cache, and every deal and layer
        reads the same map.
        """
        known = self._owner_maps.get(key)
        if known is None:
            known = self._owner_maps[key] = build()
        return known

    def custom_field_definitions(self, level: int) -> dict[Any, dict[str, Any]]:
        """The custom-field definitions a Program (1) or Layer (2) carries.

        A definition's level says which object holds it, and two of them belong
        to both: the server puts a ProgramAndLayer field in a deal's array and
        in every layer's, and a LayerAndEcon field in the layer's. Matching the
        level exactly would drop those, so the rule is written once here rather
        than at each of the places that filters definitions.

        Held for the session, like the map built from it: the definitions do
        not change under the cache, and a deal's every layer would otherwise
        rebuild the same dict.
        """
        known = self._custom_field_definitions.get(level)
        if known is None:
            wanted = _DEFINITION_LEVELS.get(level, frozenset({level}))
            known = {
                field_id: field_def
                for field_id, field_def in self._by_id("custom_fields").items()
                if (field_def.get("level") in wanted)
                or (field_def.get("level") not in _KNOWN_DEFINITION_LEVELS)
            }
            self._custom_field_definitions[level] = known
        return known

    def attribute_owners(
        self, level: int, table_data_level_ids: tuple[int, ...], layer_types: bool
    ) -> dict[str, list[NameOwner]]:
        """Attribute name -> every definition that gives a deal or a layer that name.

        Over every custom field and custom table the object's level declares
        and, for a layer, every premium and limit/attachment type, so a name
        means the same on every deal whatever values it carries. A name with
        more than one owner is refused. Held for the session.

        Args:
            level: Custom-field level of the object: 1 for a deal, 2 for a layer
            table_data_level_ids: dataLevelId values of the object's custom tables
            layer_types: Whether premium and limit/attachment types count, as
                they do on a layer
        """

        def build() -> dict[str, list[NameOwner]]:
            # Two fields with the identical name are told apart by ID.
            owners = _named_owners(
                self.custom_field_definitions(level),
                "custom field",
                "get_custom_field",
                "get_custom_field",
            )
            more = [self.table_owners(table_data_level_ids)]
            if layer_types:
                more.append(self._layer_type_owners())
            for other in more:
                for attribute, others in other.items():
                    owners.setdefault(attribute, []).extend(others)
            return owners

        return self._owner_map(
            ("attributes", level, table_data_level_ids, layer_types), build
        )

    def _layer_type_owners(self) -> dict[str, list[NameOwner]]:
        """Attribute name -> every premium and limit/attachment type that gives a layer it."""

        def build() -> dict[str, list[NameOwner]]:
            # layer.py imports this module, so its accessor map is read here.
            from .models.layer import _TYPE_ACCESSORS

            rows = {
                "premium type": self._layer_premium_types,
                "limit/attachment type": self._layer_limit_attach_types,
            }
            owners: dict[str, list[NameOwner]] = {}
            for kind, accessors in _TYPE_ACCESSORS.items():
                typed = _snake_owners(
                    rows[kind], kind, accessors, argument_is_name=False
                )
                for attribute, others in typed.items():
                    owners.setdefault(attribute, []).extend(others)
            return owners

        return self._owner_map(("layer types",), build)

    def _active_in_display_order(
        self, table: str, predicate: Callable[[Any], Any] | None = None
    ) -> list[Any]:
        """Active rows of a reference table, sorted by the platform's sort order.

        Reads the session-cached ReferenceTable, which already drops inactive
        rows and wraps each in its model, rather than rebuilding both per deal.
        Returns a new list every call, so a caller cannot disturb that cache.
        """
        return sorted(
            (
                row
                for row in self.reference_table(table)
                if predicate is None or predicate(row)
            ),
            key=lambda row: row.sort_order or 0,
        )

    def get_external_ref_type(self, identifier: int | str) -> ExternalRefType | None:
        """Get external ref type by ID or name (case-insensitive)."""
        return self._lookup(
            identifier, self._by_id("external_ref_types"), ExternalRefType
        )

    def has_external_ref_type_id(self, type_id: Any) -> bool:
        """Whether an external reference type has this ID. Unlike
        :meth:`get_external_ref_type`, a name is not taken for one."""
        return type_id in self._by_id("external_ref_types")

    def get_custom_table_columns(self, table_id: int) -> list[dict[str, Any]]:
        """Get column definitions for a custom table.

        Grouped on first use: every Program and Layer asks for each of its
        tables, so scanning the whole column list per table meant re-reading
        every definition in the tenant once per table per object.
        """
        if self._custom_table_columns_by_table is None:
            grouped: dict[Any, list[dict[str, Any]]] = {}
            for col in self._custom_table_columns:
                grouped.setdefault(col.get("customTableDefinitionId"), []).append(col)
            self._custom_table_columns_by_table = grouped
        # A copy: the grouped lists are the cache's own, and a caller that
        # sorted or appended to one would reorder every later read.
        return list(self._custom_table_columns_by_table.get(table_id, ()))

    def get_peril(self, identifier: int | str) -> Peril | None:
        """
        Get peril by ID, code or name.

        Args:
            identifier: Either an integer ID or a string code/name

        Returns:
            Peril instance or None if not found

        Example:
            >>> peril = cache.get_peril(1)             # By ID
            >>> peril = cache.get_peril("EQ")          # By code
            >>> peril = cache.get_peril("Earthquake")  # By name
        """
        return self._lookup(identifier, self._by_id("perils"), Peril)

    def get_region(self, identifier: int | str) -> Region | None:
        """
        Get region by ID, code or name.

        Args:
            identifier: Either an integer ID or a string code/name

        Returns:
            Region instance or None if not found

        Example:
            >>> region = cache.get_region(1)      # By ID
            >>> region = cache.get_region("NA")   # By code
        """
        # Region is the only reference model that also takes the cache.
        return self._lookup(
            identifier, self._by_id("regions"), lambda row: Region(row, self)
        )

    def get_all_regions(self) -> list[Region]:
        """
        Get all regions.

        Kept for Region.children / Region.all_descendants, which walk the full
        set to find their descendants. The public collection is client.regions.

        Returns:
            List of all Region instances
        """
        return [Region(data, self) for data in self._by_id("regions").values()]

    def get_vendor(self, identifier: int | str) -> Vendor | None:
        """Get vendor by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("vendors"), Vendor)

    def get_variant(self, identifier: int | str) -> Variant | None:
        """Get variant by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("variants"), Variant)

    def get_perspective(self, identifier: int | str) -> Perspective | None:
        """Get perspective by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("perspectives"), Perspective)

    def get_event_set(self, identifier: int | str) -> EventSet | None:
        """Get event set by ID or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("event_sets"), EventSet)

    def get_role(self, identifier: str | None) -> Role | None:
        """Get an Identity role by its GUID or name (case-insensitive)."""
        return self._lookup(identifier, self._by_id("roles"), Role)

    def get_user(self, identifier: str | None) -> User | None:
        """Get an Identity user by GUID, email, or "First Last" name.

        The lookup is case-insensitive. Returns None when the identifier is
        None, so a caller can pass an unassigned ``userId`` straight through.
        """
        return self._lookup(identifier, self._by_id("users"), User)

    def active_program_roles(self) -> list[Role]:
        """Every role a deal can assign, in the platform's display order.

        A deal's Roles panel lists these whether or not anyone holds them, so
        Program.roles walks this list rather than the deal's own rows.
        """
        return self._active_in_display_order(
            "roles", lambda role: role.program_role_flag
        )

    def build_custom_table_row(
        self, raw_row: dict[str, Any], table_id: int
    ) -> dict[str, Any]:
        """
        Build a custom table row with proper column names.

        Automatically converts datetime strings to date or datetime objects,
        same as custom fields. Lookup columns (valueType=5) are automatically
        resolved to display labels using accessible object definitions.

        Args:
            raw_row: Raw row data with numValue1, textValue1, etc.
            table_id: Custom table definition ID

        Returns:
            Dictionary with actual column names as keys
        """
        from .models._custom_table_fields import (
            LOOKUP_VALUE_TYPE,
            field_name_for_column,
        )

        columns = self.get_custom_table_columns(table_id)
        result = {}

        for col in columns:
            field_name = field_name_for_column(col)
            if field_name is None:
                continue

            value = raw_row.get(field_name)

            # Resolve lookup fields to display labels
            if col["valueType"] == LOOKUP_VALUE_TYPE and value is not None:
                lookup_object_id = col.get("lookupObjectId")
                if lookup_object_id is not None:
                    value = self.resolve_lookup_value(lookup_object_id, value)

            # Parse datetime strings automatically (same as custom fields)
            result[col["name"]] = parse_datetime_string(value)

        return result
