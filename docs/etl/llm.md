# Language model steps

A language model is an odd step in a pipeline. It is slow, it costs money on
every call, it gives a different answer each time, and its answer can be
wrong in ways no type check catches. It is also very good at turning a table
into a paragraph. This chapter covers how to fit one into an ETL, from what
the newsroom test learned writing a front page every two hours from the
night's data.

## Give it facts, not the database

The model should see exactly the facts it may use, already chosen and
computed by earlier tasks, and nothing else. Name the source of every fact in
the facts themselves.

```python
@vf.task
def facts(day: str) -> dict:
    return {
        "lichess_top_blitz_players": top_players("blitz", limit=3),
        "nasa_asteroids_next_week": asteroid_summary(day),
        "fda_class_1_recalls_this_week": recall_summary(day),
    }
```

In the newsroom test the first version used keys such as `top_players`, and
the model wrote that the players led Chess.com, a site the data never came
from. With the source in the key, that mistake stopped. A model fills gaps
with what is likely, so leave as few gaps as possible.

## Ask for structured output

Ask for JSON that matches a schema, and check it with a type hint like any
other output. Free text that a later task has to parse is a second chance for
things to go wrong.

```python
class Edition(BaseModel):
    headline: str
    lede: str
    sections: list[Section]


@vf.task(retries=2, timeout=900)
def write(facts: dict) -> Edition:
    answer = ask_model(WRITER_PROMPT, json.dumps(facts), schema=Edition.model_json_schema())
    return Edition.model_validate(answer)
```

## Check it with a second call

A second call that compares the text with the facts catches much of what the
first one gets wrong. `vf.judge` makes that call after the task returns, and
`vf.repair` feeds its objections back to the writer for the next draft, a
few times at most.

```python
# Prices from the provider's price list. These are only an example.
claude = vf.anthropic("claude-haiku-5-5", price=(1.0, 5.0))

CHECKED = vf.judge(
    "Does every figure, name, date and source in the edition come from the"
    " facts, without presenting a correlation as a cause?",
    claude,
    sees=["facts"],
)


@vf.task(retries=2, timeout=900, verify=[vf.schema(), CHECKED], on_reject=vf.repair(2))
def write(facts: dict, feedback: vf.Feedback, ctx: vf.Context) -> Edition:
    return write_draft(facts, feedback, ctx)
```

After the third rejection the task fails. Each rejected draft stays in the
history with the judge's reason and the tokens and cost of the call, so you
can see what the judge objected to and what the drafts cost.
[Checking outputs](../verification.md) covers judges in full.

Tune the judge as carefully as the writer. In the newsroom test the first
reviewer rejected nearly everything, and the first edition took nine drafts
over three attempts. Once its question asked only about wrong figures, names,
dates or sources, and correlation presented as cause, the editions of the
night needed one or two drafts each. A judge is not a guarantee either. The
one that let "Chess.com" through had read the facts.

[A hundred summaries](../demo.md) is a complete flow built this way, which
runs without a key.

## Count the money

Every call costs something, including the drafts that were rejected and the
attempts that failed. `vf.judge` stores what its calls used by itself. Put the
writer's calls in a [step](../steps.md) and record what each one used, and
`vetflow show` adds everything up for the run.

```python
def write_draft(facts: dict, objections: list[str], ctx: vf.Context) -> dict:
    prompt = writer_prompt(facts, objections)

    def ask(prompt: str) -> dict:
        reply = ask_model(prompt, schema=Edition.model_json_schema())
        ctx.record_usage(reply.input_tokens, reply.output_tokens, reply.cost)
        return json.loads(reply.text)

    return ctx.step("write", ask, request=prompt)
```

The step also saves money. When a later line of the task fails, or the process
dies, the retry takes the draft that was already paid for.

Give the task a [budget](../budgets.md), so that a bad night has a price you
chose. It covers the writer and the judge, over every draft and every retry.

```python
@vf.task(retries=2, budget=vf.budget(cost=0.10), verify=[CHECKED], on_reject=vf.repair(2))
```

Put a ceiling on each call too, if the client allows it, and keep the number
of drafts and of retries small, since they multiply. With a small model, the
newsroom test spent 0.21 dollars on 34 calls in one night, about six tenths of
a cent per call.

## Cache, time out and keep it apart

- **Cache** a model step when its facts are the same, so that a rerun after a
  later failure does not pay again. A front page that should be written fresh
  every time is not cached.
- **Time out** generously. A model call can take minutes, and a writer and a
  reviewer loop several times that. The newsroom edition allowed 15 minutes.
- **Keep it at the end** of the flow, or in a flow of its own. The data should
  load whether or not the model is available, and a front page is easy to
  write again from data that is already loaded.
