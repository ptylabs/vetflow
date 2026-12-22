# Where data may go

Some data must not leave the places it is meant for. A summary written by a
model on someone else's servers is fine for public news and may not be for
the list of customers. A label says what kind of data a task returns, vetflow
works out which tasks that data reaches, and a policy refuses the flow when
one of them would send it where it must not go.

## Labels and policies

```rust
let flow = Flow::new("crm")
    .task(Task::new("customers", read_customers).labels(["pii"]))
    .task(Task::new("summary", write_summary).after(["customers"]).sends_to(["openai"]))
    .policy(Policy::deny("pii").to(["openai"]));
```

`labels` goes on the task that brings the data in, and any text works as a
label. From there it reaches every task that runs after that one, and those
after them, without repeating it. `sends_to` says where the body of a task
sends what it handles, with names of your own choice, and `policy` says where
a label must not go. `Policy::deny("pii")` without `to` denies every
destination.

This flow does not start. Neither `run`, `check` nor the daemon accept it, and
the error says why.

```text
invalid flow crm: task `summary` sends to `openai` what it reads from
`customers`, labelled `pii`, and a policy denies it
```

A task that reads data with a label that has a policy has to say where it
sends it, even if that is nowhere, with an empty `sends_to`. Otherwise a task
someone forgot to declare would pass as if it were safe. Tasks that touch no
such data, and flows without policies, need nothing.

A policy also holds for the tasks of [a flow used as a task](tasks.md), and
the one that such a flow brings with it holds inside it.

## Taking the data out

A task that anonymises what it reads declares it with `removes`, and the tasks
after it no longer handle that label.

```rust
Task::new("anonymise", strip_names)
    .after(["customers"])
    .removes(["pii"])
    .sends_to([] as [&str; 0])
    .verify("no names left", no_names_left)
```

Such a task needs a [verifier](verification.md) or the approval of a person,
since from then on everything trusts its output, and the flow is refused
without one. The label is only gone once that check has passed. What the
check never saw keeps it, and that is what the task spawns others with, and
the reasons it fails with, which a task with `run_if` or one after a tolerated
failure can read.

The verifiers of a task look at its output and at what it read, so a judge
sends them to its model. `verifiers_send_to(["anthropic"])` declares that, and
policies treat it like any other destination.

## Seeing them

`vetflow show` has a LABELS column when a task of the run has any, and
`vetflow task` and `--json` give them too. They are the labels of what the
task handles, and once it succeeds those of its output. They are stored with
each step of the history, so [`vetflow verify`](cli.md) notices if someone
changes them, and they can be read without the master key. A label is
therefore a kind of data, and never the data itself.

## What it does not do

vetflow checks what tasks declare. A task that sends data somewhere and does
not say so is not stopped, because its body can reach the network like the
rest of your program. The labels are about whole outputs, so a task counts as
reading everything of the tasks it runs after, even if it only uses a
harmless field. The parameters of a run have no labels. If they hold personal
data, put the label on the tasks that read them.
