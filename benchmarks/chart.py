"""Draws benchmarks/results.json for the README, and prints it as tables.

python3 benchmarks/chart.py
"""

import json
from collections.abc import Callable
from dataclasses import dataclass
from math import log10
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
IMAGES = HERE.parent / "docs" / "images"

# Background, text, quieter text, lines, dots of the others and dots of vetflow.
LIGHT = ("#ffffff", "#1f2328", "#59636e", "#d1d9e0", "#818b98", "#257de0")
DARK = ("#0d1117", "#f0f6fc", "#9198a1", "#3d444d", "#7d8590", "#338ced")

WIDTH, NAMES, PANEL, GAP = 880, 205, 210, 15
TOP, ROW = 78, 30


def time(seconds: float) -> str:
    if seconds < 0.9995:
        return f"{seconds * 1000:.0f} ms"
    return f"{seconds:.1f} s".replace(".0 ", " ")


def size(megabytes: float) -> str:
    if megabytes < 1000:
        return f"{megabytes:.0f} MB"
    return f"{megabytes / 1000:.1f} GB".replace(".0 ", " ")


@dataclass
class Panel:
    title: str
    values: dict[str, float]
    written: Callable[[float], str]
    # The scale is logarithmic, and leaves room for the last label.
    lowest: float
    highest: float
    ticks: list[float]

    def place(self, value: float) -> float:
        return PANEL * log10(value / self.lowest) / log10(self.highest / self.lowest)


def draw(
    title: str, about: str, systems: list[str], panels: list[Panel], colors: tuple
) -> str:
    background, ink, quiet, line, other, ours = colors
    bottom = TOP + ROW * len(systems)
    height = bottom + 34
    svg = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}"'
        f' width="{WIDTH}" height="{height}" role="img" font-size="13"'
        ' font-family="-apple-system, Segoe UI, Helvetica, Arial, sans-serif">',
        f"<title>{title}</title>",
        f'<rect width="100%" height="100%" fill="{background}"/>',
        f'<text x="0" y="20" font-size="15" font-weight="600" fill="{ink}">'
        f"{title}</text>",
        f'<text x="0" y="40" fill="{quiet}">{about}</text>',
    ]
    for column, panel in enumerate(panels):
        left = NAMES + column * (PANEL + GAP)
        svg.append(
            f'<text x="{left}" y="{TOP - 8}" font-weight="600"'
            f' fill="{ink}">{panel.title}</text>'
        )
        for tick in panel.ticks:
            x = left + panel.place(tick)
            svg.append(f'<path d="M{x:.1f} {TOP}V{bottom}" stroke="{line}"/>')
            svg.append(
                f'<text x="{x:.1f}" y="{bottom + 18}" font-size="11"'
                f' text-anchor="middle" fill="{quiet}">{panel.written(tick)}</text>'
            )
        for row, system in enumerate(systems):
            value = panel.values[system]
            x, y = left + panel.place(value), TOP + ROW * (row + 0.5)
            mine = system.startswith("vetflow")
            dot = ours if mine else other
            svg.append(f'<circle cx="{x:.1f}" cy="{y}" r="5" fill="{dot}"/>')
            # The background around the letters keeps the lines from crossing them.
            svg.append(
                f'<text x="{x + 10:.1f}" y="{y + 4.5}" fill="{ink}"'
                f' font-weight="{600 if mine else 400}" stroke="{background}"'
                f' stroke-width="4" paint-order="stroke">{panel.written(value)}</text>'
            )
    for row, system in enumerate(systems):
        weight = 600 if system.startswith("vetflow") else 400
        svg.append(
            f'<text x="0" y="{TOP + ROW * (row + 0.5) + 4.5}" fill="{ink}"'
            f' font-weight="{weight}">{system}</text>'
        )
    return "\n".join([*svg, "</svg>", ""])


def save(name: str, *drawing: object) -> None:
    (IMAGES / f"{name}-light.svg").write_text(draw(*drawing, LIGHT))
    (IMAGES / f"{name}-dark.svg").write_text(draw(*drawing, DARK))


def table(systems: list[str], columns: dict[str, Callable[[str], str]]) -> None:
    print("| System |", " | ".join(columns), "|")
    print("| --- |", " | ".join("---:" for _ in columns), "|")
    for system in systems:
        print(
            f"| {system} |", " | ".join(cell(system) for cell in columns.values()), "|"
        )
    print()


def main() -> None:
    results = json.loads((HERE / "results.json").read_text())

    def times(shape: str) -> dict[str, float]:
        return {
            name: median(result["seconds"][shape]) for name, result in results.items()
        }

    def used(what: str) -> dict[str, float]:
        return {name: result["used"][what] for name, result in results.items()}

    one, row, wide = times("chain 1"), times("chain 20"), times("wide 200")
    rest, cpu = used("memory at rest, MB"), used("CPU of a run, s")
    installed = used("installed, MB")
    systems = sorted(results, key=lambda name: one[name] + row[name] + wide[name])

    ticks = [0.01, 0.1, 1, 10]
    save(
        "benchmark",
        "Time to run a flow whose tasks do nothing",
        "Median of five runs on one machine. Less is better, and each line is ten times"
        " the one before.",
        systems,
        [
            Panel("1 task", one, time, 0.005, 150, ticks),
            Panel("20 in a row", row, time, 0.005, 150, ticks),
            Panel("200 in parallel", wide, time, 0.005, 150, ticks),
        ],
    )
    save(
        "resources",
        "What each one uses, with its server and its database",
        "Less is better, and each line is ten times the one before.",
        systems,
        [
            Panel("Memory while it waits", rest, size, 15, 10000, [100, 1000]),
            Panel("CPU for 200 tasks", cpu, time, 0.03, 900, [0.1, 1, 10, 100]),
            Panel("Size once installed", installed, size, 15, 10000, [100, 1000]),
        ],
    )

    table(
        systems,
        {
            "1 task": lambda name: time(one[name]),
            "20 in a row": lambda name: time(row[name]),
            "200 in parallel": lambda name: time(wide[name]),
        },
    )
    highest, idle = used("highest memory, MB"), used("CPU at rest, % of a core")
    processes, disk = used("processes at rest"), used("disk of a run, KB")
    packages = used("packages")
    table(
        systems,
        {
            "Processes": lambda name: str(processes[name]),
            "Memory at rest": lambda name: size(rest[name]),
            "Memory at most": lambda name: size(highest[name]),
            "CPU at rest": lambda name: f"{idle[name]:.1f} %",
            "CPU for 200 tasks": lambda name: time(cpu[name]),
            "Disk for 200 tasks": lambda name: f"{disk[name]:.0f} KB",
            "Packages": lambda name: str(packages[name]),
            "Installed": lambda name: size(installed[name]),
        },
    )


if __name__ == "__main__":
    main()
