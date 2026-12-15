"""A week of weather in two cities, from a real public API.

    uv run python examples/weather.py [day] [folder]

It downloads the daily weather of Madrid and Oslo for the seven days up to
``day`` (yesterday by default) from Open-Meteo, which needs no key, and
writes a Markdown report that compares both cities. Each download is retried
when the network fails and gives up after 20 seconds per attempt. It is
cached by day, so a second run for the same day takes both downloads from the
cache and only writes the report again. Everything it writes goes to
``folder``, ``weather`` by default, including its own vetflow store.

With ``WEATHER_SAVED`` set to a folder, the downloads read ``madrid.json`` and
``oslo.json`` from it instead of calling the API. The tests use the saved
responses in ``examples/weather`` for 2026-12-14, so they never depend on the
network.
"""

import datetime
import json
import os
import sys
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path

import vetflow as vf

API = "https://api.open-meteo.com/v1/forecast"


@dataclass
class Day:
    date: str
    high: float
    low: float
    rain: float


def download(city: str, latitude: float, longitude: float, day: str) -> list[Day]:
    """The seven days up to ``day`` for one place, from the API or from a
    saved response."""
    print(f"downloading {city}", flush=True)
    saved = os.environ.get("WEATHER_SAVED")
    if saved:
        body = (Path(saved) / f"{city.lower()}.json").read_text()
    else:
        end = datetime.date.fromisoformat(day)
        query = urllib.parse.urlencode(
            {
                "latitude": latitude,
                "longitude": longitude,
                "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
                "timezone": "auto",
                "start_date": str(end - datetime.timedelta(days=6)),
                "end_date": str(end),
            }
        )
        with urllib.request.urlopen(f"{API}?{query}", timeout=15) as response:
            body = response.read().decode()
    daily = json.loads(body)["daily"]
    return [
        Day(date, high, low, rain)
        for date, high, low, rain in zip(
            daily["time"],
            daily["temperature_2m_max"],
            daily["temperature_2m_min"],
            daily["precipitation_sum"],
            strict=True,
        )
    ]


# One task per city. The run parameter `day` is part of the cache key, so a
# new day downloads again and the same day comes from the cache.


@vf.task(cache=True, retries=3, retry_delay=1, timeout=20)
def madrid(day: str) -> list[Day]:
    return download("Madrid", 40.42, -3.70, day)


@vf.task(cache=True, retries=3, retry_delay=1, timeout=20)
def oslo(day: str) -> list[Day]:
    return download("Oslo", 59.91, 10.75, day)


@vf.task
def report(madrid: list[Day], oslo: list[Day], day: str, folder: str) -> str:
    """Writes the comparison as Markdown and returns its path."""
    lines = [
        f"# Madrid and Oslo, the week up to {day}",
        "",
        "| Day | Madrid high | Madrid low | Madrid rain"
        " | Oslo high | Oslo low | Oslo rain |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for m, o in zip(madrid, oslo, strict=True):
        lines.append(
            f"| {m.date} | {m.high} °C | {m.low} °C | {m.rain} mm"
            f" | {o.high} °C | {o.low} °C | {o.rain} mm |"
        )
    madrid_high = sum(d.high for d in madrid) / len(madrid)
    oslo_high = sum(d.high for d in oslo) / len(oslo)
    lines += [
        "",
        f"Madrid's highs averaged {madrid_high:.1f} °C and Oslo's {oslo_high:.1f} °C,"
        f" {abs(madrid_high - oslo_high):.1f} degrees apart. It rained"
        f" {sum(d.rain for d in madrid):.1f} mm in Madrid and"
        f" {sum(d.rain for d in oslo):.1f} mm in Oslo.",
    ]
    path = Path(folder) / f"weather-{day}.md"
    path.write_text("\n".join(lines) + "\n")
    return str(path)


flow = vf.Flow("weather", [madrid, oslo, report], project="weather-example")

if __name__ == "__main__":
    yesterday = datetime.date.today() - datetime.timedelta(days=1)
    day = sys.argv[1] if len(sys.argv) > 1 else str(yesterday)
    folder = Path(sys.argv[2] if len(sys.argv) > 2 else "weather").resolve()
    folder.mkdir(parents=True, exist_ok=True)
    result = vf.run(flow, store=folder / "vetflow.db", day=day, folder=str(folder))
    print(result.run_id, result.state)
    if not result.ok:
        sys.exit(f"tasks: {result.tasks}")
    print(f"report written to {result.outputs['report']}")
