# Taking a run to your machine

A run failed on the server and you want to know why, with its real data and your own
tools. `vetflow pull` brings it whole, which is its history, parameters, outputs, logs,
steps and verdicts. Everything that the other commands show of a run of your own, they
show of this one.

```sh
vetflow --host minipc pull 01M9WETP
vetflow show 01M9WETP
```

Then correct the code and run it again from where it broke. The tasks before that one
keep the outputs they had on the server, and the [steps](steps.md) get the answers that
were recorded there, so no model is called and no data is fetched again.

```python
report = vf.replay(flow, "01M9WETP3WQCHG77GEWZ7BTWYS", start="load")
```

`vetflow replay 01M9WETP --from load` does the same when a daemon on your machine serves
the flow. The flow has to have the same project and name as on the server. [Running a run
again without its calls](replay.md) says what happens when the code has changed. What a
task does outside its steps happens again, so a task that writes to a database writes to
the one that your machine is set up for.

The other machine has to be known here and has to let you in, as [From another
machine](remote.md) explains, with a role that reads content. That is any of `reader`,
`operator` and `approver`, who could already read the same things one by one. The run has
to have ended.

## In a file

When the two machines cannot reach each other, the run goes in a file. Only the owner of
the key that it is packed for can read it, so it can travel by mail or on a disk. Whoever
wants the run prints their key with `vetflow remote` and sends it, since it is no secret.

```sh
vetflow pack 01M9WETP --for 5f1c...e2 > run.vetflow
```

The key can also be the name of someone whom `vetflow remote allow` knows. On the other
side, say once whose runs you accept, and take it.

```sh
vetflow remote trust minipc 9ab4...07
vetflow unpack run.vetflow
```

## What it is once it is here

A run that was pulled is there to be read and replayed. It never goes on, so it cannot be
retried or approved, and nothing counts it as a run of this store. The schedules, the
[cache](cache.md), the statistics, the metrics, the backfills, `vf.changed` and `vf.usual`
all leave it out. `vetflow runs` says where it came from. `prune` and `shred` work on it
as on any other.

`vetflow verify` checks it with the signatures it had on the server. Pulling a run makes
the key of that machine known here. If people approved something in the run, their keys have to
be known too, and `vetflow remote trust ana 77c0...1d` adds the one of each.

`vetflow show` on the server lists who took a copy, and when. Shredding a run there
does not reach the copies.

## What is protected

The run travels encrypted from the store of one machine to the store of the other, and is never
written down or sent in the clear. What arrives is refused unless it is whole, comes from
a key you know and has a history that is intact. The server's master key and the keys of
its other runs stay there. The key of this run does travel, sealed for you alone, and your store seals
it with its own master key.

[Secrets](secrets.md) are not in a run, so they do not travel. Labelled data does. The
[labels](labels.md) arrive with it, and the policies of the flow hold for a replay as they
do for any run, but they do not stop who may read a run from taking it. If some data must
not leave the server, do not give others a role that reads content.

Both machines need a vetflow with the same [format of the store](store-format.md). The
files that an output only names, as in [Large files](etl/large-files.md), stay where they
are. A run is read whole into memory on its way, so one with gigabytes of outputs needs as much.

In Rust these are `Store::pack` and `Store::unpack`.
