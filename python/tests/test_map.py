"""Tasks that run once per element of a list made during the run."""

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from history import failure_reason

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


@dataclass
class Station:
    id: str
    height: int


class Weather:
    """Three stations, and what was asked to each."""

    def __init__(self) -> None:
        self.stations = [Station("madrid", 657), Station("oslo", 23)]
        self.asked: list[str] = []
        self.down: set[str] = set()


weather = Weather()


@pytest.fixture(autouse=True)
def fresh_weather() -> Iterator[None]:
    weather.__init__()  # type: ignore[misc]
    yield


@vf.task
def stations() -> list[Station]:
    return weather.stations


@vf.task(cache=True, version="1")
def fetch(station: Station) -> dict[str, int]:
    # The element arrives as the object its type hint says.
    weather.asked.append(station.id)
    if station.id in weather.down:
        raise ConnectionError(f"no answer from {station.id}")
    return {station.id: station.height}


@vf.task
def report(fetch: list[dict[str, int]]) -> dict[str, int]:
    return {name: height for reading in fetch for name, height in reading.items()}


def by_id(station: Station) -> str:
    return station.id


def test_maps_over_objects_and_collects_the_outputs(store: Path) -> None:
    flow = vf.Flow("weather", [stations, fetch.map(over=stations), report])
    done = vf.run(flow, store=store)
    assert done.ok
    assert done.outputs["report"] == {"madrid": 657, "oslo": 23}
    assert done.tasks["fetch[0]"] == done.tasks["fetch"] == "done"


def test_a_failed_instance_is_the_only_one_a_new_run_repeats(store: Path) -> None:
    flow = vf.Flow("weather", [stations, fetch.map(over="stations", key=by_id), report])
    weather.down = {"oslo"}
    failed = vf.run(flow, store=store)
    assert failed.tasks["fetch[oslo]"] == "failed"
    assert failed.tasks["report"] == "skipped"
    with pytest.raises(vf.RunFailed, match=r"at fetch, fetch\[oslo\]"):
        failed.raise_for_failure()

    weather.down.clear()
    weather.asked.clear()
    assert vf.run(flow, store=store).ok
    assert weather.asked == ["oslo"]


def test_tolerates_some_failures(store: Path) -> None:
    weather.down = {"oslo"}
    mapped = fetch.map(over="stations", tolerate=1)
    done = vf.run(vf.Flow("weather", [stations, mapped, report]), store=store)
    assert done.ok
    assert done.outputs["report"] == {"madrid": 657}


def test_the_next_task_knows_which_ones_failed(store: Path) -> None:
    """Ten dates of which two never answer, as in a real download."""
    asked: list[str] = []

    @vf.task
    def dates() -> list[str]:
        return [f"2026-12-{day:02}" for day in range(1, 11)]

    @vf.task(cache=True, version="1", retries=2, retry_delay=0.01)
    def download(date: str) -> str:
        asked.append(date)
        if date in ("2026-12-03", "2026-12-07"):
            raise ConnectionError(f"503 for {date}")
        return date

    @vf.task
    def summary(
        download: list[str], failures: vf.Failures
    ) -> tuple[int, list[tuple[str, str]]]:
        return len(download), list(failures.items())

    mapped = download.map(over=dates, key=str, tolerate=2)
    flow = vf.Flow("dates", [dates, mapped, summary])
    done = vf.run(flow, store=store)
    assert done.ok
    assert done.outputs["summary"] == [
        8,
        [
            ["download[2026-12-03]", "failed: ConnectionError: 503 for 2026-12-03"],
            ["download[2026-12-07]", "failed: ConnectionError: 503 for 2026-12-07"],
        ],
    ]
    asked.clear()
    vf.run(flow, store=store)
    assert sorted(asked) == ["2026-12-03"] * 3 + ["2026-12-07"] * 3


def test_the_element_goes_to_the_named_parameter(store: Path) -> None:
    @vf.task
    def numbers() -> list[int]:
        return [1, 2, 3]

    @vf.task
    def scale(number: int, factor: int, offset: int = 0) -> int:
        return number * factor + offset

    flow = vf.Flow("scale", [numbers, scale.map(over="numbers", item="number")])
    assert vf.run(flow, store=store, factor=10).outputs["scale"] == [10, 20, 30]
    with pytest.raises(TypeError, match="needs the run parameters factor"):
        vf.run(flow, store=store)
    with pytest.raises(TypeError, match="no task that reads the run parameters number"):
        vf.run(flow, store=store, number=1, factor=1)


def test_an_async_task_maps_too(store: Path) -> None:
    @vf.task
    def numbers() -> list[int]:
        return [1, 2]

    @vf.task
    async def double(number: int) -> int:
        return number * 2

    flow = vf.Flow("double", [numbers, double.map(over="numbers")])
    assert vf.run(flow, store=store).outputs["double"] == [2, 4]


def test_a_verifier_sees_the_element(store: Path) -> None:
    seen = []

    @vf.task
    def numbers() -> list[int]:
        return [1, 2]

    def is_double(output: int) -> bool:
        seen.append(output)
        return output % 2 == 0

    @vf.task(verify=[vf.check(is_double)])
    def double(number: int) -> int:
        return number * 2

    flow = vf.Flow("double", [numbers, double.map(over="numbers")])
    assert vf.run(flow, store=store).tasks["double"] == "verified"
    assert sorted(seen) == [2, 4]


@pytest.mark.parametrize(
    ("key", "reason"),
    [
        (lambda s: "same", "two elements have the key `same`"),
        (lambda s: s.height, "returned int and not str"),
        (lambda s: s.missing, "AttributeError"),
    ],
)
def test_a_bad_key_fails_the_task(store: Path, key: object, reason: str) -> None:
    mapped = fetch.map(over="stations", key=key)  # type: ignore[arg-type]
    failed = vf.run(vf.Flow("weather", [stations, mapped]), store=store)
    assert failed.tasks == {"stations": "done", "fetch": "failed"}
    assert reason in failure_reason(store, failed.run_id, "fetch")
    assert weather.asked == []


def test_the_flow_limits_the_instances(store: Path) -> None:
    flow = vf.Flow("weather", [stations, fetch.map(over="stations")], max_instances=1)
    failed = vf.run(flow, store=store)
    assert "more than 1 instances" in failure_reason(store, failed.run_id, "fetch")
    with pytest.raises(ValueError, match="max_instances"):
        vf.Flow("weather", [stations], max_instances=0)


def test_wrong_maps_are_refused_when_the_flow_is_declared() -> None:
    def between(a: int, b: int) -> int:
        return a + b

    def whole(stations: list[Station]) -> int:
        return len(stations)

    cases = [
        (vf.task(between).map(over="stations"), "Pass item=.* are a, b"),
        (vf.task(whole).map(over="stations"), "never the list"),
        (vf.task(lambda: 1, name="nothing").map(over="stations"), "could be are none"),
        (report.map(over="stations", item="fetch"), "already gets"),
    ]
    for mapped, message in cases:
        with pytest.raises(TypeError, match=message):
            vf.Flow("weather", [stations, fetch, mapped])
    with pytest.raises(TypeError, match="no parameter city"):
        fetch.map(over="stations", item="city")
    with pytest.raises(ValueError, match="tolerate"):
        fetch.map(over="stations", tolerate=-1)


def test_mapping_leaves_the_task_as_it_was(store: Path) -> None:
    fetch.map(over="stations")
    assert fetch.mapping is None
    assert fetch(Station("lima", 154)) == {"lima": 154}


def test_a_long_list_of_failures_stays_readable(store: Path) -> None:
    weather.stations = [Station(f"s{n}", n) for n in range(30)]
    weather.down = {s.id for s in weather.stations}
    flow = vf.Flow("weather", [stations, fetch.map(over="stations")])
    failed = vf.run(flow, store=store)
    with pytest.raises(vf.RunFailed, match="and 21 more") as raised:
        failed.raise_for_failure()
    # The mapped task itself is the tenth name.
    assert str(raised.value).count("fetch[") == 9
