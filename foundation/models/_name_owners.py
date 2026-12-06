"""What gives an object a dot-notation name, and the error when more than one thing does.

The SDK names custom fields, custom tables, premium and limit/attachment types,
categories and external reference types in snake_case, and two of them can come
out the same. The SDK does not choose between them: reading or writing such a
name raises AmbiguousNameError, which names every definition that has it and
the call that reaches each one by itself.
"""

import json
from dataclasses import dataclass
from typing import Any

from ..exceptions import AmbiguousNameError
from ..utils import camel_to_snake


@dataclass(frozen=True)
class NameOwner:
    """One definition that gives an object an attribute name."""

    #: What it is, as the error message says it: "custom field", "custom table", ...
    kind: str
    #: Its name as Foundation shows it.
    name: str
    id: Any
    #: The method that reads it by itself (``get_custom_field``), or None when
    #: no call can tell it apart from the others. _SETTERS names the one that
    #: writes it.
    method: str | None
    #: What that method is given: the name, or the ID.
    argument: Any = None


#: The call that writes what each reading method reads. Categories and external
#: references are read-only, so their methods have none.
_SETTERS = {
    "get_custom_field": "set_custom_field",
    "get_custom_table": "set_custom_table",
    "get_premium": "set_premium",
    "get_limit": "set_limit",
    "get_attachment": "set_attachment",
}


def call(method: str, argument: Any, value: bool = False) -> str:
    """A call as a user would type it: ``get_custom_field("Net Ceded")``, or
    with ``value`` a write such as ``set_custom_field("Net Ceded", ...)``."""
    shown = (
        json.dumps(argument, ensure_ascii=False)
        if isinstance(argument, str)
        else str(argument)
    )
    return f"{method}({shown}, ...)" if value else f"{method}({shown})"


def owners_named(
    owners: dict[str, list[NameOwner]],
    name: str,
    kind: str | None = None,
    snake_case: bool = True,
) -> list[NameOwner]:
    """The definitions a name an accessor was given means.

    Those whose name as Foundation shows it is exactly ``name``; failing that,
    and when ``snake_case``, those whose snake_case name it is. Only those of
    ``kind``, if given.
    """

    def of_kind(found: list[NameOwner]) -> list[NameOwner]:
        return found if kind is None else [o for o in found if o.kind == kind]

    exact = [o for o in of_kind(owners.get(camel_to_snake(name), [])) if o.name == name]
    if exact or not snake_case:
        return exact
    return of_kind(owners.get(name, []))


def raise_if_ambiguous(
    owner: str, written: str, owners: list[NameOwner], write: bool = False
) -> None:
    """Refuse what code wrote when it names more than one definition.

    Args:
        owner: The object as code writes it, e.g. "layer" or "program.categories"
        written: What follows the dot: "net_ceded_premium", or
            'get_custom_field("Commentary")'
        owners: Every definition it names
        write: Whether the code was writing, so the message offers the calls
            that write rather than those that read

    Raises:
        AmbiguousNameError: If there is more than one
    """
    if len(owners) < 2:
        return
    things = [f'the {o.kind} "{o.name}" (ID {o.id})' for o in owners]
    listed = ", ".join(things[:-1]) + " and " + things[-1]
    both = "both" if len(owners) == 2 else "all"
    if write:
        calls = [
            f"{owner}.{call(_SETTERS[o.method], o.argument, value=True)}"
            for o in owners
            if o.method in _SETTERS
        ]
    else:
        calls = [
            f"{owner}.{call(o.method, o.argument)}"
            for o in owners
            if o.method is not None
        ]
    remedy = (
        f"Use {', '.join(calls)} instead, or rename one of them in Foundation."
        if calls
        else "Rename one of them in Foundation to reach them."
    )
    raise AmbiguousNameError(
        f"{owner}.{written} is ambiguous: {listed} {both} have that name in the "
        f"Python SDK. {remedy}"
    )
