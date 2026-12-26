"""The public names of the package. ``api.txt`` lists them with their parameters,
so that a change to them is seen in the pull request that makes it.

After a change that is meant, ``python python/tests/test_api.py`` writes it again.
"""

import inspect
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import vetflow as vf

LISTED = Path(__file__).parent / "api.txt"


def parameters(function: Any) -> str:
    """The parameters with their defaults, without the hints, whose text
    depends on the version of Python."""
    signature = inspect.signature(function)
    bare = [
        p.replace(annotation=inspect.Parameter.empty)
        for p in signature.parameters.values()
        if p.name != "self"
    ]
    return str(inspect.Signature(bare))


def public_api() -> Iterator[str]:
    for name in sorted(vf.__all__):
        value = getattr(vf, name)
        if inspect.isclass(value):
            made = inspect.isfunction(vars(value).get("__init__"))
            yield f"class {name}{parameters(value) if made else ''}"
            for member, found in sorted(vars(value).items()):
                if member.startswith("_"):
                    continue
                if inspect.isfunction(found):
                    yield f"  {member}{parameters(found)}"
                else:
                    yield f"  {member}"
        elif inspect.isfunction(value):
            yield f"{name}{parameters(value)}"
        elif inspect.ismodule(value):
            yield f"module {name}"
            for member, found in sorted(vars(value).items()):
                own = getattr(found, "__module__", None) == value.__name__
                if own and inspect.isfunction(found):
                    yield f"  {member}{parameters(found)}"
        else:
            yield name


def test_the_public_names_change_only_on_purpose() -> None:
    assert list(public_api()) == LISTED.read_text().splitlines()


if __name__ == "__main__":
    LISTED.write_text("".join(f"{line}\n" for line in public_api()))
