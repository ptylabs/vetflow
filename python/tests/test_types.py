"""Type hints that cannot match are refused before anything runs, and hints
that can work never are."""

import datetime
import decimal
import enum
import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, Literal

import pydantic
import pytest
from typing_extensions import TypedDict  # pydantic needs this one before 3.12

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


@dataclass
class Row:
    id: int
    name: str = "x"


@dataclass
class Id:
    id: int


@dataclass
class Sale:
    id: int
    total: float


class Model(pydantic.BaseModel):
    id: int
    when: datetime.date


class Closed(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra="forbid")
    id: int


class Aliased(pydantic.BaseModel):
    id: int = pydantic.Field(validation_alias=pydantic.AliasChoices("ID", "id"))


class Parsed(pydantic.BaseModel):
    """Reads its id from text too."""

    id: int

    @pydantic.model_validator(mode="before")
    @classmethod
    def from_text(cls, value: Any) -> Any:
        return {"id": value} if isinstance(value, str) else value


class Validated(pydantic.BaseModel):
    """Fields that read or store something else than their type."""

    size: Annotated[int, pydantic.BeforeValidator(lambda v: v if v == 1 else len(v))]
    text: Annotated[int, pydantic.AfterValidator(lambda v: [v])]
    even: Annotated[int, pydantic.WrapValidator(lambda v, inner: "two")]
    any: Annotated[int, pydantic.PlainSerializer(lambda v: {"v": v})]


@dataclass
class After:
    text: list[int]


@dataclass
class Wrap:
    even: str


@dataclass
class Serialized:
    any: dict[str, int]


@dataclass
class Before:
    size: list[int]
    text: int
    even: list[int]
    any: int


class Hidden(pydantic.BaseModel):
    id: int

    @pydantic.field_serializer("id")
    def as_list(self, value: int) -> Any:
        return [value]


class Typed(TypedDict, total=False):
    id: int


class Color(enum.Enum):
    RED = "red"


class Level(enum.IntEnum):
    LOW = 1


class Tree(pydantic.BaseModel):
    children: "list[Tree]"


def flow_of(returned: Any, read: Any, value: Any = None) -> vf.Flow:
    def first() -> Any:
        return value

    def second(first: Any) -> None: ...

    first.__annotations__["return"] = returned
    second.__annotations__["first"] = read
    return vf.Flow("types", [vf.task(first), vf.task(second)])


# Each hint with values of it. Every value of a hint that is refused somewhere
# has to fail there at run time as well.
SAMPLES: list[tuple[Any, list[Any]]] = [
    (int, [0, 1, 5]),
    (float, [1.0, 2.5]),
    (bool, [True, False]),
    (str, ["", "5", "true", "red", "2026-01-01", "P1D", "a"]),
    (bytes, [b"5"]),
    (type(None), [None]),
    (decimal.Decimal, [decimal.Decimal("5")]),
    (uuid.UUID, [uuid.UUID(int=1)]),
    (Path, [Path("a")]),
    (datetime.date, [datetime.date(2026, 1, 1)]),
    (datetime.datetime, [datetime.datetime(2026, 1, 1)]),
    (datetime.time, [datetime.time(1, 2)]),
    (datetime.timedelta, [datetime.timedelta(days=1)]),
    (Color, [Color.RED]),
    (Level, [Level.LOW]),
    (Literal["red"], ["red"]),
    (Literal[1], [1]),
    (list[int], [[1, 2]]),
    (list[str], [["1", "2"], ["a", "b"]]),
    (set[int], [{1, 2}]),
    (tuple[int, ...], [(1, 2)]),
    (tuple[int, str], [(1, "2")]),
    (tuple[int], [(1,)]),
    (dict[str, int], [{"id": 1}, {"id": 1, "total": 2}]),
    (dict[str, str], [{"id": "1", "when": "2026-01-01"}, {"id": "a"}]),
    (Row, [Row(1)]),
    (Id, [Id(1)]),
    (Sale, [Sale(1, 2.5)]),
    (Model, [Model(id=1, when=datetime.date(2026, 1, 1))]),
    (Closed, [Closed(id=1)]),
    (Aliased, [Aliased(ID=1)]),
    (Parsed, [Parsed(id=1)]),
    (Hidden, [Hidden(id=1)]),
    (Typed, [{"id": 1}]),
    (Tree, [Tree(children=[Tree(children=[])])]),
    (Validated, [Validated(size=[1], text=1, even=2, any=3)]),
    (Before, [Before(size=[1, 2], text=1, even=[2], any=3)]),
    (After, [After([1])]),
    (Wrap, [Wrap("a")]),
    (Serialized, [Serialized({"v": 1})]),
    (int | list[int], []),
    (int | Callable[[], int], []),
    (Annotated[int, pydantic.Field(gt=0)], [1, 5]),
    (Annotated[str, pydantic.Field(max_length=1)], ["5", "a"]),
    (Annotated[list[int], pydantic.Field(min_length=2)], [[1, 2]]),
    (Annotated[int, pydantic.BeforeValidator(len)], []),
    (Annotated[int, pydantic.AfterValidator(lambda v: [v])], [1]),
    (Annotated[int, pydantic.PlainSerializer(lambda v: {"v": v})], [1]),
    (Annotated[int, "a note"], [1]),
    (Any, [1, "a"]),
]


def refusal(flow: vf.Flow) -> str:
    """Why the engine refuses the flow, or an empty text. It looks at the flow
    before the store, and this store cannot be opened, so nothing runs."""
    with pytest.raises((ValueError, RuntimeError)) as err:
        vf.resume(flow, "none", store="/nonexistent/runs.db")
    if "unable to open" in str(err.value):
        return ""
    return str(err.value)


def works(flow: vf.Flow, value: Any) -> bool:
    """Whether ``value`` gets from the first task to the second."""
    first, second = flow._specs
    stored = json.loads(first._output(value))
    try:
        second._arguments(json.dumps({"first": stored}), "{}", {}, "{}", "[]", None)
    except TypeError:
        return False
    return True


@pytest.mark.filterwarnings("ignore:Pydantic serializer")
def test_only_what_fails_at_run_time_is_refused() -> None:
    """Crosses every hint with every other one, against what pydantic does."""
    refused = 0
    for returned, values in SAMPLES:
        for read, _ in SAMPLES:
            flow = flow_of(returned, read)
            why = refusal(flow)
            refused += bool(why)
            for value in values if why else []:
                assert not works(flow, value), (returned, read, value, why)
    # Enough to know that the check does something.
    assert refused > 500


@pytest.mark.filterwarnings("ignore:Pydantic serializer")
def test_every_hint_reads_what_it_returns() -> None:
    for hint, values in SAMPLES:
        flow = flow_of(hint, hint)
        if all(works(flow, value) for value in values):
            assert refusal(flow) == "", hint


@pytest.mark.parametrize(
    ("returned", "read", "why"),
    [
        (str, list[Row], "is a string where it needs a list"),
        (list[Row] | None, list[Row], "is null where it needs a list"),
        (list[Id], list[Sale], "at `[]` has no `total`"),
        (Sale, dict[str, list[int]], "at `id` is an integer where it needs a list"),
        (Sale, Closed, "has `total`, which is not expected"),
        (dict[str, list[int]], Id, "at `id` is a list where it needs an integer"),
        (int, str, "is an integer where it needs a string"),
        (None, datetime.date, "is null where it needs a date"),
    ],
)
def test_the_message_says_where(returned: Any, read: Any, why: str) -> None:
    message = refusal(flow_of(returned, read))
    expected = f"task `second` cannot read what `first` gives it, which {why}"
    assert message.endswith(expected), message


def test_a_flow_with_wrong_types_does_nothing(store: Path) -> None:
    ran = []

    @vf.task
    def fetch() -> dict[str, int]:
        ran.append("fetch")
        return {}

    @vf.task
    def load(fetch: list[Row]) -> None: ...

    with pytest.raises(ValueError, match="is an object where it needs a list"):
        vf.run(vf.Flow("rows", [fetch, load]), store=store)
    assert not ran


def test_mapped_and_spawned_tasks_are_checked_by_element() -> None:
    @vf.task
    def ids() -> list[str]: ...  # type: ignore[empty-body]

    @vf.task
    def fetch(row: Row) -> int: ...  # type: ignore[empty-body]

    @vf.task(depends_on=vf.when(lambda ids: True))
    def show(name: str) -> int: ...  # type: ignore[empty-body]

    @vf.task
    def total(show: list[str]) -> None: ...

    why = refusal(vf.Flow("f", [ids, fetch.map(over=ids)]))
    assert why.endswith("at `[]` is a string where it needs an object")
    assert refusal(vf.Flow("f", [ids, show.map(over=ids)])) == ""
    why = refusal(vf.Flow("f", [ids, show.map(over=ids), total]))
    assert why.endswith("at `[]` is an integer where it needs a string")

    def few(ids: list[str]) -> bool: ...  # type: ignore[empty-body]

    @vf.task(depends_on=vf.when(few))
    def each(ids: str) -> None: ...

    # The condition of a mapped task reads the list and the body an element.
    why = refusal(vf.Flow("f", [ids, each.map(over=ids, item="ids")]))
    assert why == ""


def test_a_schema_of_its_own_says_nothing_about_the_return_hint() -> None:
    @vf.task(verify=[vf.schema(list[int])])
    def ask() -> str: ...  # type: ignore[empty-body]

    @vf.task(name="ask", verify=[vf.schema()])
    def ask_hint() -> str: ...  # type: ignore[empty-body]

    @vf.task
    def use(ask: list[int]) -> None: ...

    assert refusal(vf.Flow("f", [ask, use])) == ""
    assert "is a string" in refusal(vf.Flow("f", [ask_hint, use]))
