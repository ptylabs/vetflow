"""Draws benchmarks/results.json for the README, and prints it as a table.

python3 benchmarks/chart.py
"""

import json
from math import log10
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
IMAGES = HERE.parent / "docs" / "images"
TITLES = {"chain 1": "1 task", "chain 20": "20 in a row", "wide 200": "200 in parallel"}

# Background, text, quieter text, lines, dots of the others and dots of vetflow.
LIGHT = ("#ffffff", "#1f2328", "#59636e", "#d1d9e0", "#818b98", "#257de0")
DARK = ("#0d1117", "#f0f6fc", "#9198a1", "#3d444d", "#7d8590", "#338ced")

WIDTH, NAMES, PANEL, GAP = 880, 205, 210, 15
TOP, ROW = 78, 30
# The scale is logarithmic, from 5 ms, and leaves room for the last label.
LOWEST, HIGHEST = 0.005, 150
TICKS = {0.01: "10 ms", 0.1: "100 ms", 1: "1 s", 10: "10 s"}


def place(seconds: float) -> float:
    return PANEL * log10(seconds / LOWEST) / log10(HIGHEST / LOWEST)


def written(seconds: float) -> str:
    if seconds < 0.9995:
        return f"{seconds * 1000:.0f} ms"
    return f"{seconds:.1f} s"


def draw(rows: dict[str, dict[str, float]], colors: tuple[str, ...]) -> str:
    background, ink, quiet, line, other, ours = colors
    bottom = TOP + ROW * len(rows)
    height = bottom + 34
    svg = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}"'
        f' width="{WIDTH}" height="{height}" role="img" font-size="13"'
        ' font-family="-apple-system, Segoe UI, Helvetica, Arial, sans-serif">',
        "<title>Time that each system takes to run a flow of empty tasks</title>",
        f'<rect width="100%" height="100%" fill="{background}"/>',
        f'<text x="0" y="20" font-size="15" font-weight="600" fill="{ink}">'
        "Time to run a flow whose tasks do nothing</text>",
        f'<text x="0" y="40" fill="{quiet}">'
        "Median of five runs on one machine. Less is better, and each line is ten times"
        " the one before.</text>",
    ]
    for column, (shape, title) in enumerate(TITLES.items()):
        left = NAMES + column * (PANEL + GAP)
        svg.append(
            f'<text x="{left}" y="{TOP - 8}" font-weight="600"'
            f' fill="{ink}">{title}</text>'
        )
        for seconds, label in TICKS.items():
            x = left + place(seconds)
            svg.append(f'<path d="M{x:.1f} {TOP}V{bottom}" stroke="{line}"/>')
            svg.append(
                f'<text x="{x:.1f}" y="{bottom + 18}" font-size="11"'
                f' text-anchor="middle" fill="{quiet}">{label}</text>'
            )
        for row, (system, medians) in enumerate(rows.items()):
            x, y = left + place(medians[shape]), TOP + ROW * (row + 0.5)
            mine = system.startswith("vetflow")
            dot = ours if mine else other
            svg.append(f'<circle cx="{x:.1f}" cy="{y}" r="5" fill="{dot}"/>')
            # The background around the letters keeps the lines from crossing them.
            svg.append(
                f'<text x="{x + 10:.1f}" y="{y + 4.5}" fill="{ink}"'
                f' font-weight="{600 if mine else 400}" stroke="{background}"'
                f' stroke-width="4" paint-order="stroke">'
                f"{written(medians[shape])}</text>"
            )
    for row, system in enumerate(rows):
        weight = 600 if system.startswith("vetflow") else 400
        svg.append(
            f'<text x="0" y="{TOP + ROW * (row + 0.5) + 4.5}" fill="{ink}"'
            f' font-weight="{weight}">{system}</text>'
        )
    return "\n".join([*svg, "</svg>", ""])


def main() -> None:
    results = json.loads((HERE / "results.json").read_text())
    medians = {
        system: {shape: median(seconds) for shape, seconds in shapes.items()}
        for system, shapes in results.items()
    }
    rows = dict(sorted(medians.items(), key=lambda row: sum(row[1].values())))
    (IMAGES / "benchmark-light.svg").write_text(draw(rows, LIGHT))
    (IMAGES / "benchmark-dark.svg").write_text(draw(rows, DARK))
    print("| |", " | ".join(TITLES.values()), "|")
    print("| --- | ---: | ---: | ---: |")
    for system, shapes in rows.items():
        print(f"| {system} |", " | ".join(written(shapes[s]) for s in TITLES), "|")


if __name__ == "__main__":
    main()
