"""Run configurations picked from the reference runs for a deal or a layer."""

from collections.abc import Iterable
from typing import Any

from .run_configuration import RunConfiguration
from .run_configurations import RunConfigurations
from .unavailable_reference_run import UnavailableReferenceRun


class ReferenceRunConfigurations(RunConfigurations):
    """The reference runs a deal or a layer can use, as run configurations.

    Returned by ``program.get_reference_run_configurations()`` and
    ``layer.get_reference_run_configurations()``. Each configuration is
    labelled with its reference run's name and carries the run's ID in
    ``reference_run_id``. Nothing here is saved to the deal.

    ``unavailable`` lists the reference runs of every preference group where
    no run fits, each with the reason.

    ``as_pandas()`` / ``as_polars()`` add a ``reference_run_id`` column to the
    columns of :class:`RunConfigurations`.

    Example:
        >>> configs = program.get_reference_run_configurations()
        >>> config = configs.get_by_label("Cedant - REF")
        >>> if config:
        ...     losses = layer.layered_losses.as_polars(config)
        >>> for run in configs.unavailable:
        ...     print(run.name, run.reason)
    """

    def __init__(
        self,
        configurations: Iterable[RunConfiguration],
        unavailable: Iterable[UnavailableReferenceRun],
    ):
        """Initialize from configurations already built.

        Args:
            configurations: The configurations of the reference runs that fit.
            unavailable: The reference runs of the groups where none fits.
        """
        # RunConfigurations.__init__ builds its items from API dictionaries;
        # these are built already, so start empty and add them.
        super().__init__([])
        self.extend(configurations)
        self.unavailable: list[UnavailableReferenceRun] = list(unavailable)

    def _to_records(self) -> list[dict[str, Any]]:
        records = super()._to_records()
        for record, config in zip(records, self, strict=True):
            record["reference_run_id"] = config.reference_run_id
        return records

    def describe(self) -> None:
        """Display the configurations and the unavailable reference runs.

        Example:
            >>> program.get_reference_run_configurations().describe()
        """
        print("=" * 80)
        print(f"REFERENCE RUN CONFIGURATIONS ({len(self)} configurations)")
        print("=" * 80)
        print()
        print(
            f"  {'Label':<25} {'Ref. Run':<10} {'Sim Years':<12} "
            f"{'Vendor':<8} {'Event Set':<10} {'Currency':<9}"
        )
        print(f"  {'-' * 25} {'-' * 10} {'-' * 12} {'-' * 8} {'-' * 10} {'-' * 9}")
        for c in self:
            print(
                f"  {str(c.label)[:23]:<25} {c.reference_run_id!s:<10} "
                f"{c.sim_years!s:<12} {c.vendor_id!s:<8} "
                f"{c.event_set_id!s:<10} {c.currency_code!s:<9}"
            )
        print()
        print(f"UNAVAILABLE ({len(self.unavailable)} reference runs):")
        if not self.unavailable:
            print("  (none)")
        for run in self.unavailable:
            print(
                f"  {run.name} (ID {run.reference_run_id}, group "
                f"{run.preference_group}, order {run.preference_order})"
            )
            print(f"    {run.reason}")
        print()
        print("METHODS:")
        print("  get_by_label(label) -> RunConfiguration")
        print("  as_pandas()         -> pandas.DataFrame")
        print("  as_polars()         -> polars.DataFrame")
        print("=" * 80)
        print()

    def __repr__(self) -> str:
        """String representation of the collection."""
        labels = [c.label for c in self]
        return (
            f"ReferenceRunConfigurations({len(self)} configurations: {labels}, "
            f"{len(self.unavailable)} unavailable)"
        )
