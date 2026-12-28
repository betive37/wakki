"""All owner combinations, including unreachable conflicting evidence."""

from itertools import product
from typing import get_args

from pydantic import TypeAdapter

from wakki_core.ownership import Action, Child, New, Old, Ownership, Published, Stored


def test_every_owner_combination() -> None:
    # Table rows: previous x candidate. Columns: child x receipt x storage.
    conflict = "I" * 27
    restore = "RCCIIICCCWCCIIICCCWCCIIICCC"
    grant = "ACCIIICCCWCCIIICCCWCCIIICCC"
    old = "OCCIIICCC" * 3
    new = "NCCNCCCCC" + "WCCWCCCCC" * 2
    table = (
        (old, conflict, conflict, conflict, conflict, conflict),
        (restore, restore, grant, conflict, restore, conflict),
        (restore, restore, grant, new, "RCCIIICCCRCCIIICCCWCCIIICCC", conflict),
        (conflict,) * 6,
    )
    outcomes = dict(zip("ICWORAN", get_args(Action), strict=True))
    oracle = "".join("".join(row) for row in table)
    inputs = TypeAdapter(list[Ownership]).validate_python(
        list(product(*(get_args(axis) for axis in (Old, New, Child, Published, Stored))))
    )
    assert len(set(inputs)) == len(inputs) == len(oracle) == 648
    expected = list(zip(inputs, oracle, strict=True))
    for state, key in [*expected, *reversed(expected)]:
        assert state.decide() == outcomes[key], state
