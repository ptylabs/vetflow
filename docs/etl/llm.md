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
    answer, cost = ask_model(WRITER_PROMPT, json.dumps(facts), schema=Edition.model_json_schema())
    record_cost(cost)
    return Edition.model_validate(answer)
```

## Check it with a second call

A second call that compares the text with the facts catches much of what the
first one gets wrong. Feed its objections back to the writer and try again,
a few times at most.

```python
@vf.task(retries=2, timeout=900)
def write_and_check(facts: dict) -> Edition:
    objections: list[str] = []
    for _ in range(3):
        draft = write_draft(facts, objections)
        review = review_draft(draft, facts)
        if review.approved:
            return draft
        objections = review.objections
    raise ValueError("rejected three times: " + "; ".join(objections))
```

The writer and the reviewer are in one task because the objections have to
reach the next draft, and only the final, approved draft is worth storing.
After three rejections the task fails, and vetflow's retries start the whole
exchange again.

Tune the reviewer as carefully as the writer. In the newsroom test the first
reviewer rejected nearly everything, and the first edition took nine drafts
over three attempts. Once its prompt said to reject only wrong figures, names,
dates or sources, and correlation presented as cause, the editions of the
night needed one or two drafts each. A reviewer is not a guarantee either.
The one that let "Chess.com" through had read the facts.

vetflow does not see the drafts, the objections or their cost, since they
happen inside one task. Verifiers that run after a task, with the objections
fed back by vetflow itself and recorded in the history, are designed in
[Verification](../design/verification.md).

## Count the money

Every call costs something, including the drafts that were rejected and the
attempts that failed. Add up the cost of every call where someone will see it,
in a table or a counter, not only in the output of the task that succeeded.

```python
def record_cost(usd: float) -> None:
    with psycopg.connect(DATABASE_URL) as db:
        db.execute("UPDATE llm_spend SET usd = usd + %s, calls = calls + 1", (usd,))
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
