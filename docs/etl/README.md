# Building an ETL

An ETL takes data from where it is produced, extracts it, turns it into the
shape that is needed, transforms it, and writes it where it is used, loads it.
The idea fits in one sentence, and a first version often fits in one script.
What makes an ETL hard is everything that happens after the first version
works. A source answers with errors for an hour. A file turns out to be
40 GB. The machine reboots in the middle of a load. A run takes longer than
the interval between two runs. Someone asks why yesterday's numbers changed.

This part of the book is a guide to writing an ETL that survives those days,
with vetflow doing the bookkeeping. Each chapter takes one stage or one
concern, explains the choices, and shows the code.

1. [Shaping the flow](shape.md) decides what each task does and what it
   returns.
2. [Extract](extract.md) talks to APIs that fail, limit and paginate.
3. [Large files](large-files.md) moves data that does not fit in a task's
   output.
4. [Load](load.md) writes to a database so that a repeated run does no harm.
5. [Running on a schedule](schedule.md) chooses when runs start and what each
   one covers.
6. [Operating it](operate.md) watches it run, notices failures and fixes them.
7. [Language model steps](llm.md) adds a step whose output cannot be trusted
   blindly.
8. [A complete example](example.md) puts it all together in one runnable
   file.

## Five rules

Most of the guide comes back to a handful of rules. They are worth keeping in
mind from the first task.

- **One task, one thing that can fail.** A retry repeats the whole task, so a
  task that does four things repeats all four when the fourth fails.
- **Every task can run twice.** After a crash or a retry, a task runs again
  from its first line. Reading is always safe, and writing has to be made
  safe.
- **Outputs are small.** A task's output is stored in the vetflow store. Big
  data goes to a file or a table, and the task returns where it went.
- **Runs say what they cover.** A run for one day, one month or one batch is
  easy to repeat, compare and backfill. A run for "whatever is new" is not.
- **Failures are expected.** Retries, logs and the history are there so that a
  failure at three in the morning is a line in a log and not a lost night of
  data.

## Where the advice comes from

The guide draws on a test in which vetflow ran a small newsroom for a night,
fed by public data. There were eight flows. One read Hacker News, GitHub and
Google News every fifteen minutes. One read NASA's feeds on asteroids, natural
events and exoplanets. One read drug recalls from the FDA and clinical trials.
One downloaded and parsed the monthly archives of Lichess, 49 months and 134
million chess games in one night. One correlated yearly series across all of
them. Every two hours, a language model wrote a front page from the data, and
a second call checked it. There were about 600 runs, every one of them
succeeded, and eleven needed a retry on the way. The numbers quoted in these
chapters come from that night.
