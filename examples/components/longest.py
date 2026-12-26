"""Finds the longest word of an article, as a component written in Python."""

import json
import sys

# componentize-py makes this module when it builds the component.
from wit.exports.wasi.cli_v0_2 import run


@run.guest
class Longest:
    def run(self) -> None:
        article = json.load(sys.stdin)["inputs"]["article"]
        words = [word.strip(".,") for word in article.split()]
        print(f"looking at {len(words)} words", file=sys.stderr)
        json.dump(max(words, key=len), sys.stdout)
