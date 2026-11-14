"""A reference run that a deal or a layer has no losses for."""

from dataclasses import dataclass


@dataclass(frozen=True, kw_only=True)
class UnavailableReferenceRun:
    """A reference run in a preference group where no run fits.

    A preference group lists one label's reference runs in the order they are
    tried. When none of them fits, every run of the group is reported here,
    each with its own reason; a group where a later run fits is a fallback,
    not an unavailable one, and is not reported.

    Attributes:
        reference_run_id: ID of the reference run.
        name: Name of the reference run, the label its configuration would carry.
        preference_group: The preference group the run belongs to.
        preference_order: Its place in the group; lower is tried first.
        reason: Why the run does not fit, naming what is missing.

    Example:
        >>> configs = program.get_reference_run_configurations()
        >>> for run in configs.unavailable:
        ...     print(f"{run.name} (order {run.preference_order}): {run.reason}")
    """

    reference_run_id: int
    name: str
    preference_group: int
    preference_order: int
    reason: str
