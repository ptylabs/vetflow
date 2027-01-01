# Checking outputs

A task can return without an error and still be wrong, as a summary written
by a language model often is. A verifier looks at each output before the
tasks after it can use it, and a policy decides what a rejection does. A task
whose verifiers all pass ends as `verified` instead of `done`, and the tasks
after it wait while they check it.

There are three kinds built in. A check is any function that returns true or
false, a schema compares the output with the shape it should have, and a
judge asks a language model a yes or no question about it.

## From Python

Verifiers go in `verify` and the policy in `on_reject`. They run in the order
they are listed, and the first rejection stops the rest.

```python
import vetflow as vf

# The price of a million input and output tokens, from the provider's price
# list. These numbers are only an example.
claude = vf.anthropic("claude-haiku-5-5", price=(1.0, 5.0))


def short_enough(summary: Summary) -> bool:
    return len(summary.text.split()) <= 200


@vf.task(
    verify=[
        vf.schema(),
        vf.check(short_enough, "more than 200 words"),
        vf.judge("Does it use only figures from the source?", claude, sees=["source"]),
    ],
    on_reject=vf.repair(2),
)
def summary(source: dict, feedback: vf.Feedback) -> Summary:
    return write_summary(source, objections=feedback)
```

`vf.check(fn, message)` passes when `fn` returns `True`. The function receives
the output as the task's return hint describes it, a `Summary` here, and
`message` is the feedback when it returns `False`. A check is stored under the
name of its function, or `check` for a lambda, and `name=` gives it another
one.

`vf.schema()` checks the output against the task's return hint, or against
the type it is given, as in `vf.schema(Summary)`. Without it, an output that
breaks the return hint fails the task as an error. With it, that output is a
rejection, and its feedback lists every mismatch, one per line, so
`vf.repair` can send them back to a model that left a field out. It has to
come first in `verify`, since the checks after it receive the output already
typed.

`vf.judge(question, model)` asks a language model the question about the
output. A yes passes, and a no is a rejection whose feedback is the model's
reason. [Judges](#judges) below covers the models and what they see.

`vf.usual(number, within=0.4)` compares a number in the output with its usual value.
[Comparing with earlier runs](#comparing-with-earlier-runs) explains it.

Changing a verifier changes the task's cache key, as changing the task does,
so an output is only reused if the same verifiers passed it.

## From Rust

A verifier is a name and an async closure that receives the output, together
with the inputs and params it was made from.

```rust
Task::new("summary", |ctx| async move { write_summary(&ctx).await })
    .after(["source"])
    .verify("short enough", |check| async move {
        let words = check.output.as_str().unwrap_or("").split_whitespace().count();
        Ok(if words <= 200 {
            Verdict::Pass
        } else {
            Verdict::Reject(format!("{words} words, the limit is 200"))
        })
    })
    .on_reject(OnReject::Repair(2))
```

Each verifier of a task needs its own name, since its verdicts are stored
under it.

With the `schema` feature, `.schema(&schema)` adds a verifier named `schema`
that checks each output against a JSON Schema, written with `json!` or made
by a crate such as `schemars`. Its feedback lists every mismatch, one per
line. A schema that is not valid fails when the task is declared.

```rust
let schema = json!({
    "type": "object",
    "properties": {"title": {"type": "string"}},
    "required": ["title"],
});
Task::new("summary", |ctx| async move { write_summary(&ctx).await })
    .schema(&schema)?
    .on_reject(OnReject::Repair(2))
```

A judge from Rust is a verifier like any other, written with the HTTP client
the program already uses. Make the call inside `check.step`, which works like
[the steps of a task](steps.md). The answer is stored, so a later attempt with
the same output does not pay for it again, the tokens are recorded with it, and
the call is not made when the [budget](budgets.md) of the task or of the run is
used up. This one uses `reqwest` and the Anthropic API.

```rust
.verify("judge", move |check| {
    let (http, key) = (http.clone(), key.clone());
    async move {
        let prompt = format!(
            "Does this summary use only figures from the source?\n\n\
             Summary: {}\n\nSource: {}\n\n\
             Answer with pass true or false and a short reason.",
            check.output, check.inputs["source"],
        );
        let request = json!({
            "model": "claude-haiku-5-5",
            "max_tokens": 1024,
            "messages": [{"role": "user", "content": prompt}],
            "tools": [{"name": "verdict", "input_schema": {
                "type": "object",
                "properties": {"reason": {"type": "string"}, "pass": {"type": "boolean"}},
                "required": ["reason", "pass"],
            }}],
            "tool_choice": {"type": "tool", "name": "verdict"},
        });
        let answer: Value = check
            .step("ask", &request, |request, step| async {
                let reply: Value = http
                    .post("https://api.anthropic.com/v1/messages")
                    .header("x-api-key", key.expose())
                    .header("anthropic-version", "2023-06-01")
                    .json(request)
                    .send().await?
                    .error_for_status()?
                    .json().await?;
                let tokens = |field: &str| reply["usage"][field].as_u64().unwrap_or(0) as u32;
                step.record_usage(Usage::tokens(tokens("input_tokens"), tokens("output_tokens")));
                Ok(reply["content"][0]["input"].clone())
            })
            .await?;
        Ok(match answer["pass"].as_bool() {
            Some(true) => Verdict::Pass,
            Some(false) => Verdict::Reject(answer["reason"].as_str().unwrap_or("").into()),
            None => return Err(TaskError::msg("the judge gave no verdict")),
        })
    }
})
```

## What a rejection does

The task's policy decides.

| Python | Rust | What it does |
| --- | --- | --- |
| `vf.retry(n)` | `OnReject::Retry(n)` | Runs the task again unchanged, up to `n` more times. |
| `vf.repair(n)` | `OnReject::Repair(n)` | Runs it again, up to `n` more times, with the reason for every earlier rejection, so a model can correct its own draft. |
| `vf.abort()` | `OnReject::Abort` | Fails the whole run at once and cancels everything else. |
| `vf.escalate()` | `OnReject::Escalate` | Leaves the output to a person, as the next section explains. |

Under repair, the reasons reach the task in a parameter annotated with
`vf.Feedback` in Python, and in `ctx.feedback` in Rust, oldest first, as
`<verifier>: <feedback>`.

Without a policy, the first rejection fails the task. Rejections and errors
count against separate limits, so `retries` still covers errors. An error
inside a verifier, such as a provider that does not answer or a judge whose
answer is not a verdict, counts as an error of the attempt, and the body runs
again on the retry.

A verifier may take ten minutes. After that it is an error too, so a service that never
answers does not hold the run for ever. `timeout=` in `vf.check` and `vf.judge` changes it,
in seconds or as a `timedelta`, and so does `verify_within` in place of `verify` in Rust. The
time that it waits for a [pool](tasks.md#limits-shared-between-runs) does not count.

## People in the loop

Some outputs need a person to look at them before they count. `vf.approve`
in `verify` makes the task wait for one once the other verifiers pass, and
`by` names who is expected to decide, as it is shown to them.

```python
@vf.task(verify=[vf.schema(), vf.approve(by="editors")], on_reject=vf.repair(2))
def announcement(facts: dict, feedback: vf.Feedback) -> Post:
    return write_post(facts, objections=feedback)
```

In Rust the same task uses `.approve("editors")`. With `vf.escalate()` as the
policy instead, a rejection by the verifiers goes to a person rather than
failing the task, with the verifier's feedback in the history so they know
why it was flagged.

Either way the task becomes `waiting`. The tasks that do not depend on it go
on, and when nothing else can, the run stops as `waiting` and no process holds
it, so a decision can take days. `vf.run` returns the run as `waiting`.

```sh
vetflow show 01M9WETP                                   # what waits, and why
vetflow task 01M9WETP/announcement                      # the output to look at
vetflow approve 01M9WETP/announcement
vetflow reject 01M9WETP/announcement --reason "the date is wrong"
```

An approval makes the task `verified`, and the run goes on. A rejection works
like a rejection by a verifier, so under `vf.repair` the task runs again with
`user:<name>: <reason>` among its feedback, and once its repairs run out it
fails. Under `vf.escalate` a rejection fails the task, since escalating it
would only ask the same person again.

A daemon continues the run as soon as a decision arrives, and leaves a waiting
run alone until then. Without a daemon, `vf.resume(flow, run_id)` continues it
after the decision, or returns it as `waiting` again if nobody decided yet.

Each decision is stored as a verdict under `user:<name>`, with the reason of
a rejection and how long the output waited, and in the history with the time
it was made. The name is the user who ran the command. The decision is signed with
their key, and `vetflow verify` checks it, as [Security](security.md) explains. An approved
output is cached like any verified one, and who approves it is part of the cache key,
so the same inputs later reuse it without asking again.

A task can also wait for another system and not for a person, see
[Waiting for an event](tasks.md#waiting-for-an-event).

## Judges

`vf.anthropic(model)` reaches Claude through the `anthropic` SDK, and
`vf.openai(model)` reaches the OpenAI API through the `openai` SDK. Each comes
as an extra, `pip install 'vetflow[anthropic]'` or
`pip install 'vetflow[openai]'`.

With `base_url`, `vf.openai` talks to any server compatible with the OpenAI
API instead, such as Ollama, vLLM or LM Studio, so a judge can run on a local
model. The server has to support structured output with a JSON schema.

```python
local = vf.openai("qwen3:8b", base_url="http://localhost:11434/v1")
```

The key comes from a [secret](secrets.md) source, `ANTHROPIC_API_KEY` or
`OPENAI_API_KEY` by default, and `api_key=` takes any other, such as
`vf.secret.file("~/.keys/anthropic")`. It is read when the judge runs and only
reaches the provider's client. A model with a `base_url` needs no key unless
it is given one.

The model sees the output and nothing else, unless `sees` names tasks the task
runs after. Their outputs are added to the question, so the judge can compare
a summary with its source. A name the task does not run after is refused when
the flow is built. Sending only what the question needs keeps each call cheap
and keeps the rest of the data away from the provider. A [policy on labelled
data](labels.md) can refuse a judge that would send it where it must not go.

A judge is stored as `judge` unless `name=` says otherwise, and two judges on
one task need different names. The question, the model and `sees` are part of
the task's cache key, while the key and the price are not, since they change
nothing in what the model is asked. `max_tokens` caps the length of the
answer, 1024 by default.

A judge counts for the limits of its service when it is given a
[pool](tasks.md#limits-shared-between-runs), as in `pool=vf.pool("anthropic",
slots=4)`. It can be the one its task runs in, since the task leaves its slot
before it is checked. An answer that is already stored waits for nothing.

## Comparing with earlier runs

A run can succeed and still load the wrong data. A source that answers with nothing,
or a day with half the rows of the one before, looks like any other success.
`vf.usual` compares a number with what it was in earlier runs.

```python
@vf.task(verify=[vf.usual(len, within=0.4, across="day")])
def orders(day: str) -> list[Order]: ...
```

```rust
Task::new("orders", |ctx| async move { load_orders(&ctx).await })
    .usual("rows", Usual::within(0.4).across(["day"]), |orders| {
        Ok(orders.as_array().map_or(0, Vec::len) as f64)
    })
```

The usual value is the median of the last 10 runs, and here the number of orders may be
up to 40% above or below it. The first argument takes the number from the output, and
without it the output is the number. Otherwise the output is rejected, with a reason such
as `30 is more than 40% away from the usual 100, the median of 10 earlier runs`, and the
policy of the task decides what follows. `last` looks at more or fewer runs.

While there are fewer than three earlier runs every number passes, and the verdict in
`vetflow task` says that there was nothing to compare with. `at_least` changes how many
it needs. When the usual value is 0, as in a count of errors, no other number is within
40% of it, so write a check of your own for that.

An earlier run counts when all of these are true.

- It is a run of the same flow that succeeded. A bad day that was rejected does not
  become the new normal.
- It ended before the task began in this run. A replay goes by when the task began in the
  run that it replays, so it compares with the same runs, as long as they are kept.
- It has the same parameters, so the orders of Oslo are not compared with those of
  Madrid. A parameter that changes in every run, such as the day, has to be named in
  `across`, or there is never anything to compare with.

When the normal value really changes, every run is rejected until someone says that it is
right. With `on_reject=vf.escalate()` a person can approve the output, and from then on it
counts like the others.

To compare in another way, give `earlier` to a check. Its function also gets what the
task returned in up to that many runs, the newest first and in the same type.

```python
def not_the_same(rates: Rates, before: list[Rates]) -> bool:
    return rates not in before


@vf.task(verify=[vf.check(not_the_same, "the source has not updated", earlier=1)])
def rates() -> Rates: ...
```

In Rust a verifier asks for them with `check.earlier(1, &[]).await?`.

The runs of a [backfill](scheduler.md#backfills) are compared in the order in which they
run and not in that of their dates. An output that comes from the [cache](cache.md) was
accepted when it was made, and it is not compared again. An earlier output with a
[label](labels.md) that the task does not have fails the attempt, as with any other data.

## What is stored

Every verdict is stored with the verifier's name, whether it passed, its
feedback and how long it took, without the time it waited for a pool.

The call of a judge is stored as a [step](steps.md) of the task it checks,
named after the judge, such as `judge/ask`. It keeps the question, the answer,
the input and output tokens, and the cost when the model was given `price`, the
cost of a million input tokens and of a million output tokens, in whatever
currency you give it. Take the numbers from the provider's price list, since
they change. The question holds the output and what `sees` adds to it, and is
encrypted like them.

Providers report tokens but not money, so without a price only the tokens are
stored, and vetflow keeps no price list that would go stale. From Rust,
`Store::verdicts(run_id)` reads the verdicts back and `Store::steps(run_id, task)`
the calls. The `verdicts` and `steps` tables of the store hold them for any
other tool.

```sql
SELECT task, attempt, name, input_tokens, output_tokens, cost
FROM steps WHERE run_id = '01JF...' ORDER BY seq;
```

A crash while the verifiers run only repeats the verifiers, because the
output is already stored, and a judge that had its answer is not asked again.
The same happens when another verifier fails with an error and the retry gives
the same output. After a rejection every judge is asked again.
