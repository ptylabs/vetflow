# vetflow-cli

The `vetflow` command, which inspects and controls the runs stored by
[vetflow](https://github.com/ptylabs/vetflow).

```sh
cargo install vetflow-cli
vetflow --store runs.db runs          # recent runs
vetflow --store runs.db show <run>    # tasks, states and timings of a run
vetflow --store runs.db retry <run>/<task>
```

Every command accepts `--json`. The full list is in
[docs/cli.md](https://github.com/ptylabs/vetflow/blob/main/docs/cli.md).
vetflow is at an early stage and its commands still change between versions.
