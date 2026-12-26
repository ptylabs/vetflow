"""Two WebAssembly components as tasks, one written in Rust and one in Python.

Neither can read a file, open a connection or see the environment, so they could be
programs that a language model wrote. Build them first.

    rustup target add wasm32-wasip2
    cd examples/components
    rustc --edition=2024 --target=wasm32-wasip2 -O words.rs -o words.wasm
    uvx componentize-py@0.26.0 -w wasi:cli/command@0.2.0 \
        componentize longest -o longest.wasm
    python flow.py

The first run compiles the components, which takes some seconds for the one in
Python, since it brings an interpreter inside.
"""

import sys

import vetflow as vf

# Another folder with the components can be given, and another store.
FOLDER = sys.argv[1] if len(sys.argv) > 1 else "."
STORE = sys.argv[2] if len(sys.argv) > 2 else None


@vf.task
def article() -> str:
    return "Lighthouses guided ships along the coast long before radio."


@vf.task(runner=vf.wasm(f"{FOLDER}/words.wasm"), timeout=60, cache=True)
def words(article: str) -> int: ...


@vf.task(runner=vf.wasm(f"{FOLDER}/longest.wasm"), timeout=60, cache=True)
def longest(article: str) -> str: ...


@vf.task
def report(words: int, longest: str) -> str:
    return f"{words} words, and the longest is {longest}"


flow = vf.Flow("components", [article, words, longest, report])

if __name__ == "__main__":
    ended = vf.run(flow, store=STORE)
    ended.raise_for_failure()
    print(ended.outputs["report"])
