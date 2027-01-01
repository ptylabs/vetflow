# Calls that are not repeated

A task that was running when its process died starts again from its first
line, and so does one that failed and has retries left. For a task that reads
a file that is fine. For one that has made twenty calls to a language model,
paid for all of them and failed on the last, it means paying for the first
nineteen again.

Wrapping each call in a step avoids it. The engine stores the answer of a step
before the task goes on, and when a later attempt reaches the same step it
gets the stored answer without making the call.

```python
@vf.task(retries=3)
def trip(city: str, ctx: vf.Context) -> Hotel:
    plan = ctx.step("plan", ask_for_a_plan, request=city)
    return ctx.step("hotel", find_hotel, request=plan, returns=Hotel)
```

```rust
Task::new("trip", |ctx| async move {
    let city: String = ctx.input("city")?;
    let plan: String = ctx.step("plan", &city, |city, _| ask_for_a_plan(city)).await?;
    let hotel: Hotel = ctx.step("hotel", &plan, |plan, _| find_hotel(plan)).await?;
    Ok(serde_json::to_value(hotel)?)
})
.retries(3)
```

If `find_hotel` fails, the next attempt takes the plan from the store and only
looks for the hotel. The same happens when the process is killed and the run
is resumed.

## Which answer belongs to which call

A step has a name and a request, which is whatever the call depends on. An
attempt gets a stored answer only when both are the same as before. When the
request changed, because a prompt now has other data in it, the call is made
again, so an old answer is never given to a new question.

Put in the request everything that changes the answer, such as the model and
the prompt. The function that makes the call receives it, so there is one place
to write it, and what the store keeps is what was sent. vetflow cannot see what
the function really sends, so use what it receives and nothing else.

Without a request, only the name tells two calls apart, which is enough when the
call never changes during a run. Leave `request` out then in Python, where the
function takes no arguments, and give `()` in Rust.

A task can make the same call several times, in a loop that asks for five
different ideas for instance. The first time gets the first answer that was
stored, the second time the second one, and so on.

## In Python

The second argument of `ctx.step` is the function that makes the call. In an
`async def` task use `step_async`, whose function returns something to await.
Several of them can run at once with `asyncio.gather`.

```python
@vf.task(retries=3)
async def trip(city: str, ctx: vf.Context) -> list[str]:
    return await asyncio.gather(
        ctx.step_async("plan", ask_for_a_plan, request=city),
        ctx.step_async("weather", ask_for_the_weather, request=city),
    )
```

The answer comes back as plain JSON data, lists, dicts, text and numbers, also
on the attempt that made the call. With `returns` it comes back as that type,
such as a pydantic model, and an answer that does not match it fails the step.

## In a WebAssembly component

A [component](programs.md#code-that-you-do-not-trust) imports the interface
`vetflow:task/steps`, which
[`task.wit`](https://github.com/ptylabs/vetflow/blob/main/crates/vetflow-core/wit/task.wit)
describes, and the tools of each language make the functions from that file. This is
how it looks in Rust with `wit-bindgen`.

```rust
use vetflow::task::steps::{Begun, Step, begin};

wit_bindgen::generate!({ path: "wit", world: "task" });

fn plan(city: &str) -> String {
    let request = serde_json::json!({ "city": city }).to_string();
    match begin("plan", &request) {
        Begun::Recorded(answer) => answer,
        Begun::Call(step) => match ask_for_a_plan(city) {
            Ok(answer) => Step::succeed(step, &answer, None),
            Err(err) => {
                Step::fail(step, &err, None);
                panic!("{err}");
            }
        },
    }
}
```

Requests and answers are JSON, as text. The last argument tells the tokens and the cost
of the call, for the [budgets](budgets.md) of the task.

To see what each step would send before any call is made, run
[a preview](preview.md).

## What is worth a step

A step suits a call that is slow, costs money or changes something outside.
Plain computation is cheaper to repeat than to store. The code between two
steps does run again on each attempt, so it should not change anything by
itself, and it should reach the same steps when it is given the same answers.

Read the answer inside the step. A step that returns text which the next line
fails to parse has succeeded, so every retry gets the same broken text. When
the parsing is part of the step, the step fails, and the retry asks again.

The answer is stored as JSON and has to be small enough to keep. For a large
file, store it somewhere and return where it is.

## When every call is made again

- A step that failed is not kept, so the next attempt calls again.
- When a verifier or a person [rejects the output](verification.md), the next
  attempt makes every call again. The answers led to an output that was not
  good, and repeating them would lead to the same one.
- A new run starts with nothing. To share results between runs, use
  [the cache](cache.md), and to run an old one again with its answers,
  [a replay](replay.md).

## A call can still happen twice

If the process dies after the service answered and before the answer was
stored, nobody knows that the call was made, and the next attempt makes it
again. It is a very short moment, but it exists. For a call that must not
happen twice, such as a payment, send an idempotency key that the service
checks, for example the run id and the name of the step.

A task that uses steps still has to be
[safe to repeat](durability.md#tasks-that-are-safe-to-repeat) in this sense.

## Seeing what a task did

`vetflow task <run>/<task>` lists the steps of every attempt, how long each
one took and why the failed ones failed. A step can also record the tokens and
the cost of its call.

```python
def draft(prompt: str) -> str:
    reply = client.ask(prompt)
    ctx.record_usage(reply.input_tokens, reply.output_tokens)
    return reply.text


text = ctx.step("draft", draft, request=prompt)
```

```rust
let answer: String = ctx
    .step("draft", &prompt, |prompt, step| async move {
        let reply = client.ask(prompt).await?;
        step.record_usage(Usage::tokens(reply.input_tokens, reply.output_tokens));
        Ok(reply.text)
    })
    .await?;
```

A [judge](verification.md) stores its calls the same way, so they are in the
list too, with names such as `judge/ask`. `vetflow show` adds everything up, for each task and for the
run, and a [budget](budgets.md) puts a limit on the total. With `--json`, `task` also has the request and the answer of every step.

Requests, answers and errors are encrypted with the key of the run, like its
outputs, and `vetflow shred` leaves none of them readable. The task's secrets
are replaced with `[redacted]` before anything is stored, and the task gets the
answer as it was stored, so that every attempt sees the same one. The name of a
step is not encrypted, so keep private data out of it.
