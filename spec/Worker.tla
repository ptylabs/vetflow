------------------------------- MODULE Worker -------------------------------
(* How a daemon runs one task on workers that are other machines.

   A worker opens a connection and waits there. The daemon gives it an attempt
   by sending `start` over that connection, and the worker answers over the same
   one, with a step it made and with how the attempt ended. Each side takes the
   other for lost when nothing arrives for a while, and then closes its end. The
   two do not notice at the same moment, so a worker may still be running an
   attempt that the daemon has given to another one, or be back over a new
   connection before the daemon has given up the old one.

   Time is not modelled. A connection that is `cut` carries nothing any more,
   and either side may notice it at any moment from then on. A worker that was
   paused for too long is one that the daemon gives up while the connection
   still works, which `GiveUpTooSoon` does.

   How the daemon keeps the run while other processes want it is in Run.tla.
   Here there is one daemon, which may restart.

   With `OneConnection` true, only what arrives over the connection that has the
   attempt counts, since the daemon drops any other. Worker.cfg checks that.
   With it false the daemon would go on reading one it gave up, and
   WorkerBroken.cfg shows TLC keeping the result of an old attempt. *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Workers,
    MaxConnections, \* enough for every worker to come back each time
    MaxTrouble,     \* cuts, deaths and pauses of workers together
    MaxRestarts,    \* of the daemon
    MaxLost,        \* losses from which on they count as failures, `MAX_LOST`
    MaxRetries,     \* as in `Task::retries`
    MaxCancels,
    OneConnection

Connections == 1..MaxConnections

VARIABLES
    state,    \* of the task: "pending", "running", "done", "failed", "cancelled"
    attempt,  \* the last one that the daemon gave to somebody
    lost,     \* workers lost by the task
    errors,
    stored,   \* whether the store has the step of the task
    opened,   \* how many connections there have been
    of,       \* the worker of each connection
    daemon,   \* the daemon's end: "unused", "idle", "busy", "closed"
    worker,   \* the worker's end, the same
    has,      \* the attempt that the worker's end runs, and what it knows
    cut,      \* whether the connection carries nothing any more
    toWorker,
    toDaemon,
    results,  \* each result kept, with the last attempt there was at that moment
    repeated, \* whether a step that was stored has been made again
    trouble,
    restarts,
    cancels

task == <<state, attempt, lost, errors>>
ends == <<opened, of, daemon, worker, has>>
wires == <<cut, toWorker, toDaemon>>
seen == <<stored, results, repeated>>
bounds == <<trouble, restarts, cancels>>
vars == <<task, ends, wires, seen, bounds>>

Final == {"done", "failed", "cancelled"}
Nothing == [attempt |-> 0, knows |-> FALSE, made |-> FALSE]

\* What is on its way to a daemon that dropped the connection counts for nothing, so
\* it is forgotten, which leaves TLC fewer states to look at.
Sent(c, message) ==
    IF OneConnection /\ daemon[c] = "closed" THEN toDaemon
    ELSE [toDaemon EXCEPT ![c] = Append(@, message)]
Forget(c) == IF OneConnection THEN [toDaemon EXCEPT ![c] = <<>>] ELSE toDaemon

Init ==
    /\ state = "pending"
    /\ attempt = 0
    /\ lost = 0
    /\ errors = 0
    /\ stored = FALSE
    /\ opened = 0
    /\ of = [c \in Connections |-> CHOOSE w \in Workers : TRUE]
    /\ daemon = [c \in Connections |-> "unused"]
    /\ worker = [c \in Connections |-> "unused"]
    /\ has = [c \in Connections |-> Nothing]
    /\ cut = [c \in Connections |-> FALSE]
    /\ toWorker = [c \in Connections |-> <<>>]
    /\ toDaemon = [c \in Connections |-> <<>>]
    /\ results = {}
    /\ repeated = FALSE
    /\ trouble = 0
    /\ restarts = 0
    /\ cancels = 0

\* `keep_working`: a worker with no connection opens one, and the daemon offers
\* it to whatever task asks.
Connect(w) ==
    /\ state \notin Final \* nobody asks for one after that
    /\ opened < MaxConnections
    /\ \A c \in 1..opened : of[c] = w => worker[c] = "closed"
    /\ opened' = opened + 1
    /\ of' = [of EXCEPT ![opened + 1] = w]
    /\ daemon' = [daemon EXCEPT ![opened + 1] = "idle"]
    /\ worker' = [worker EXCEPT ![opened + 1] = "idle"]
    /\ UNCHANGED <<task, has, wires, seen, bounds>>

\* `place` and `talk`: the attempt starts on a free worker, which is told what
\* the store has of earlier attempts.
Give(c) ==
    /\ state = "pending"
    /\ daemon[c] = "idle"
    /\ state' = "running"
    /\ attempt' = attempt + 1
    /\ daemon' = [daemon EXCEPT ![c] = "busy"]
    /\ toWorker' = [toWorker EXCEPT ![c] =
                        Append(@, [attempt |-> attempt + 1, knows |-> stored])]
    /\ UNCHANGED <<lost, errors, opened, of, worker, has, cut, toDaemon, seen, bounds>>

\* `Bench::attempt`: the body starts.
Begin(c) ==
    /\ worker[c] = "idle"
    /\ ~cut[c]
    /\ toWorker[c] /= <<>>
    /\ worker' = [worker EXCEPT ![c] = "busy"]
    /\ has' = [has EXCEPT ![c] = [attempt |-> Head(toWorker[c]).attempt,
                                  knows |-> Head(toWorker[c]).knows,
                                  made |-> FALSE]]
    /\ toWorker' = [toWorker EXCEPT ![c] = Tail(@)]
    /\ UNCHANGED <<task, opened, of, daemon, cut, toDaemon, seen, bounds>>

\* The body makes its step, unless it was told the answer.
MakeStep(c) ==
    /\ worker[c] = "busy"
    /\ ~has[c].knows
    /\ ~has[c].made
    /\ has' = [has EXCEPT ![c].made = TRUE]
    /\ toDaemon' = Sent(c, [says |-> "step", attempt |-> has[c].attempt])
    /\ repeated' = (repeated \/ (stored /\ has[c].attempt = attempt))
    /\ UNCHANGED <<task, opened, of, daemon, worker, cut, toWorker, stored, results, bounds>>

\* The body ends, and the worker is free again. The connection keeps the order,
\* so the step gets there before the result that needed it.
End(c, says) ==
    /\ worker[c] = "busy"
    /\ has[c].knows \/ has[c].made
    /\ worker' = [worker EXCEPT ![c] = "idle"]
    /\ has' = [has EXCEPT ![c] = Nothing]
    /\ toDaemon' = Sent(c, [says |-> says, attempt |-> has[c].attempt])
    /\ UNCHANGED <<task, opened, of, daemon, cut, toWorker, seen, bounds>>

\* An error of the body, or a loss past the ones that are forgiven.
Fail == IF errors < MaxRetries
        THEN state' = "pending" /\ errors' = errors + 1
        ELSE state' = "failed" /\ UNCHANGED errors

\* `talk`: the daemon reads the next message.
Hear(c) ==
    /\ daemon[c] = "busy" \/ (~OneConnection /\ daemon[c] = "closed")
    /\ state = "running"
    /\ ~cut[c]
    /\ toDaemon[c] /= <<>>
    /\ toDaemon' = [toDaemon EXCEPT ![c] = Tail(@)]
    /\ LET said == Head(toDaemon[c])
       IN IF said.says = "step"
          THEN /\ stored' = TRUE
               /\ UNCHANGED <<state, errors, daemon, results>>
          ELSE /\ daemon' = [daemon EXCEPT ![c] = IF @ = "busy" THEN "idle" ELSE @]
               /\ results' = results \cup {[of |-> said.attempt, last |-> attempt]}
               /\ UNCHANGED stored
               /\ IF said.says = "done" THEN state' = "done" /\ UNCHANGED errors ELSE Fail
    /\ UNCHANGED <<attempt, lost, opened, of, worker, has, cut, toWorker, repeated, bounds>>

\* The daemon closes its end. A task that was there starts again on another
\* worker, and after a few losses each one is an error of the task.
Drop(c) ==
    /\ daemon' = [daemon EXCEPT ![c] = "closed"]
    /\ IF daemon[c] = "busy"
       THEN /\ lost' = lost + 1
            /\ IF lost + 1 < MaxLost THEN state' = "pending" /\ UNCHANGED errors ELSE Fail
       ELSE UNCHANGED <<state, lost, errors>>
    /\ toDaemon' = Forget(c)
    /\ UNCHANGED <<attempt, opened, of, worker, has, cut, toWorker, seen>>

\* It hears nothing more from the other side.
GiveUp(c) ==
    /\ daemon[c] \in {"idle", "busy"}
    /\ cut[c] \/ (worker[c] = "closed" /\ toDaemon[c] = <<>>)
    /\ Drop(c)
    /\ UNCHANGED bounds

GiveUpTooSoon(c) ==
    /\ daemon[c] \in {"idle", "busy"}
    /\ trouble < MaxTrouble
    /\ trouble' = trouble + 1
    /\ Drop(c)
    /\ UNCHANGED <<restarts, cancels>>

\* The worker notices that the daemon is gone or gave up, and stops the body.
Leave(c) ==
    /\ worker[c] \in {"idle", "busy"}
    /\ cut[c] \/ daemon[c] = "closed"
    /\ worker' = [worker EXCEPT ![c] = "closed"]
    /\ has' = [has EXCEPT ![c] = Nothing]
    /\ toWorker' = [toWorker EXCEPT ![c] = <<>>]
    /\ UNCHANGED <<task, opened, of, daemon, cut, toDaemon, seen, bounds>>

\* The worker is turned off. It may come back, as any other.
Die(c) ==
    /\ worker[c] \in {"idle", "busy"}
    /\ trouble < MaxTrouble
    /\ trouble' = trouble + 1
    /\ worker' = [worker EXCEPT ![c] = "closed"]
    /\ has' = [has EXCEPT ![c] = Nothing]
    /\ toWorker' = [toWorker EXCEPT ![c] = <<>>]
    /\ UNCHANGED <<task, opened, of, daemon, cut, toDaemon, seen, restarts, cancels>>

Cut(c) ==
    /\ c <= opened
    /\ ~cut[c]
    /\ daemon[c] /= "closed"
    /\ worker[c] /= "closed"
    /\ trouble < MaxTrouble
    /\ trouble' = trouble + 1
    /\ cut' = [cut EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<task, ends, toWorker, toDaemon, seen, restarts, cancels>>

\* The daemon starts again. The task it was running goes back to pending, as
\* `Claim` does in Run.tla.
Restart ==
    /\ restarts < MaxRestarts
    /\ restarts' = restarts + 1
    /\ daemon' = [c \in Connections |-> IF c <= opened THEN "closed" ELSE "unused"]
    /\ state' = IF state = "running" THEN "pending" ELSE state
    /\ toDaemon' = [c \in Connections |-> <<>>]
    /\ UNCHANGED <<attempt, lost, errors, opened, of, worker, has, cut, toWorker, seen,
                   trouble, cancels>>

\* Somebody cancels the task. Its connection is dropped with the attempt, which
\* is how the worker finds out.
Cancel ==
    /\ cancels < MaxCancels
    /\ state \notin Final
    /\ cancels' = cancels + 1
    /\ state' = "cancelled"
    /\ daemon' = [c \in Connections |-> IF daemon[c] = "busy" THEN "closed" ELSE daemon[c]]
    /\ toDaemon' = [c \in Connections |-> IF daemon[c] = "busy" THEN <<>> ELSE toDaemon[c]]
    /\ UNCHANGED <<attempt, lost, errors, opened, of, worker, has, cut, toWorker, seen,
                   trouble, restarts>>

\* What goes on by itself, and so happens sooner or later.
Goes(c) ==
    \/ Give(c) \/ Begin(c) \/ MakeStep(c) \/ Hear(c) \/ GiveUp(c) \/ Leave(c)

\* The body too, but one that lost its daemon may be stuck for ever, and then
\* only `Leave` stops it.
Ends(c) == End(c, "done") \/ End(c, "failed")
EndsInTime(c) == daemon[c] = "busy" /\ ~cut[c] /\ Ends(c)

Next ==
    \/ \E w \in Workers : Connect(w)
    \/ \E c \in Connections : Goes(c) \/ Ends(c) \/ GiveUpTooSoon(c) \/ Die(c) \/ Cut(c)
    \/ Restart
    \/ Cancel

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A w \in Workers : WF_vars(Connect(w))
    /\ \A c \in Connections : WF_vars(Goes(c)) /\ WF_vars(EndsInTime(c))

-----------------------------------------------------------------------------
(* What must always hold. *)

TypeOK ==
    /\ state \in {"pending", "running"} \cup Final
    /\ opened \in 0..MaxConnections
    /\ \A c \in Connections : daemon[c] \in {"unused", "idle", "busy", "closed"}
    /\ \A c \in Connections : worker[c] \in {"unused", "idle", "busy", "closed"}

\* A result is only kept while its attempt is the last one.
LateResultsAreRefused == \A r \in results : r.of = r.last

\* The daemon has the task on one worker while it runs, and on none otherwise.
OneWorkerHasIt ==
    Cardinality({c \in Connections : daemon[c] = "busy"}) =
        IF state = "running" THEN 1 ELSE 0

\* Two workers may run the task at once, but the daemon has given up on all of
\* them but one.
OthersAreGivenUp ==
    \A c \in Connections :
        (worker[c] = "busy" /\ (has[c].attempt < attempt \/ state \in Final)) =>
            daemon[c] = "closed"

\* A step in the store is not made again by the attempt that counts.
StoredStepsStay == ~repeated

(* What must happen in the end. *)

\* However many workers are lost, the task ends.
ItEnds == <>(state \in Final)

\* Once it has, no machine goes on with it for ever.
EveryoneStops ==
    (state \in Final) ~> (\A c \in Connections : worker[c] /= "busy")
=============================================================================
