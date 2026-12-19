-------------------------------- MODULE Run --------------------------------
(* How processes drive one run of vetflow through the store.

   A process takes the run's lease, reads the last transition of every task,
   and from then on works from what it remembers. It starts attempts, records
   how they end, renews the lease from time to time and closes the run once
   every task has finished. Another process may take the run when the lease
   runs out, because the holder crashed or stalled for longer than the lease.

   The store is modelled by `owner`, `expired`, `finished` and `log`, the
   transitions table. Each process keeps only `pc` and `view`, which a crash
   loses. Time is not modelled. A stall is any moment in which the holder's
   lease runs out before it renews it, as a process stopped by the operating
   system or a machine put to sleep would see.

   With `Fenced` true, a write happens only while the writer still holds the
   run, as the store checks in the same statement. Run.cfg checks that. With
   it false, writes do not look at the lease, as before that check existed,
   and RunBroken.cfg shows TLC reopening a finished task within ten steps. *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Procs,       \* processes that may drive the run
    Tasks,       \* tasks of the run, with no dependencies between them
    MaxRetries,  \* retries after an error, as in `Task::retries`
    MaxCrashes,  \* bounds on crashes and stalls, to keep the model finite
    MaxStalls,
    Fenced

None == "none"

VARIABLES
    owner,     \* the process holding the lease, or None
    expired,   \* whether that lease has run out
    finished,  \* whether the run is closed
    log,       \* the transitions table, oldest first
    pc,        \* "idle" or "driving", per process
    view,      \* per process and task, what the process remembers
    crashes,
    stalls

vars == <<owner, expired, finished, log, pc, view, crashes, stalls>>

\* One row of the transitions table. `holder` is who held the lease when the
\* row was written, kept only to state the invariants.
Row(t, a, s, cause, p) ==
    [task |-> t, attempt |-> a, state |-> s, cause |-> cause,
     writer |-> p, holder |-> owner]

Unknown == [state |-> "unknown", attempt |-> 0, errors |-> 0]

Init ==
    /\ owner = None
    /\ expired = FALSE
    /\ finished = FALSE
    \* The run is created with every task pending.
    /\ log = [i \in 1..Cardinality(Tasks) |->
                Row(CHOOSE t \in Tasks :
                        Cardinality({u \in Tasks : u < t}) = i - 1,
                    0, "pending", "created", None)]
    /\ pc = [p \in Procs |-> "idle"]
    /\ view = [p \in Procs |-> [t \in Tasks |-> Unknown]]
    /\ crashes = 0
    /\ stalls = 0

Rows(t) == {i \in 1..Len(log) : log[i].task = t}
Last(t) == log[CHOOSE i \in Rows(t) : \A j \in Rows(t) : j <= i]
Errors(t) == Cardinality({i \in Rows(t) : log[i].cause = "error"})

\* A write to the transitions table by process p. Fenced, it only happens
\* while p holds the lease, and otherwise p finds out it lost the run.
CanWrite(p) == ~Fenced \/ owner = p

LoseRun(p) ==
    /\ pc' = [pc EXCEPT ![p] = "idle"]
    /\ view' = [view EXCEPT ![p] = [t \in Tasks |-> Unknown]]

\* `Engine::resume`: take a free or expired lease and read every task's last
\* transition. A task that was running when its process died gets a pending
\* row and starts again with a new attempt, keeping the errors it had.
Claim(p) ==
    /\ pc[p] = "idle"
    /\ ~finished
    /\ owner = None \/ expired
    /\ owner' = p
    /\ expired' = FALSE
    /\ pc' = [pc EXCEPT ![p] = "driving"]
    /\ LET wasRunning == {t \in Tasks : Last(t).state = "running"}
           order == CHOOSE f \in [1..Cardinality(wasRunning) -> wasRunning] :
                        \A i, j \in DOMAIN f : i < j => f[i] < f[j]
       IN /\ log' = log \o [i \in 1..Cardinality(wasRunning) |->
                              [Row(order[i], Last(order[i]).attempt, "pending",
                                   "interrupted", p) EXCEPT !.holder = p]]
          /\ view' = [view EXCEPT ![p] = [t \in Tasks |->
                [state |-> IF t \in wasRunning THEN "pending" ELSE Last(t).state,
                 attempt |-> Last(t).attempt,
                 errors |-> Errors(t)]]]
    /\ UNCHANGED <<finished, crashes, stalls>>

\* `keep_lease`: renewing works while the row still names p, even after it
\* expired. If another process took the run, p stops driving it.
Renew(p) ==
    /\ pc[p] = "driving"
    /\ IF owner = p
       THEN /\ expired' = FALSE
            /\ UNCHANGED <<pc, view>>
       ELSE /\ LoseRun(p)
            /\ UNCHANGED expired
    /\ UNCHANGED <<owner, finished, log, crashes, stalls>>

\* `launch_body`: a pending task starts its next attempt.
Start(p, t) ==
    /\ pc[p] = "driving"
    /\ view[p][t].state = "pending"
    /\ IF CanWrite(p)
       THEN LET a == view[p][t].attempt + 1
            IN /\ log' = Append(log, Row(t, a, "running", "started", p))
               /\ view' = [view EXCEPT ![p][t].state = "running",
                                       ![p][t].attempt = a]
               /\ UNCHANGED pc
       ELSE /\ LoseRun(p)
            /\ UNCHANGED log
    /\ UNCHANGED <<owner, expired, finished, crashes, stalls>>

\* `finish`: the attempt ends, well or with an error. An error leaves the task
\* pending while it has retries left, and fails it after that.
Finish(p, t, ok) ==
    /\ pc[p] = "driving"
    /\ view[p][t].state = "running"
    /\ IF CanWrite(p)
       THEN LET a == view[p][t].attempt
                e == view[p][t].errors
                next == IF ok THEN "done"
                        ELSE IF e < MaxRetries THEN "pending" ELSE "failed"
            IN /\ log' = Append(log, Row(t, a, next,
                                         IF ok THEN "ok" ELSE "error", p))
               /\ view' = [view EXCEPT ![p][t].state = next,
                                       ![p][t].errors = IF ok THEN e ELSE e + 1]
               /\ UNCHANGED pc
       ELSE /\ LoseRun(p)
            /\ UNCHANGED log
    /\ UNCHANGED <<owner, expired, finished, crashes, stalls>>

\* `close`: once every task has finished, the holder deletes the lease row,
\* which only works while the row still names it.
Close(p) ==
    /\ pc[p] = "driving"
    /\ \A t \in Tasks : view[p][t].state \in {"done", "failed"}
    /\ IF owner = p
       THEN /\ finished' = TRUE
            /\ owner' = None
       ELSE UNCHANGED <<finished, owner>>
    /\ LoseRun(p)
    /\ UNCHANGED <<expired, log, crashes, stalls>>

\* The process dies and forgets everything. Its lease runs out later.
Crash(p) ==
    /\ pc[p] = "driving"
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ LoseRun(p)
    /\ expired' = (owner = p \/ expired)
    /\ UNCHANGED <<owner, finished, log, stalls>>

\* The holder stops long enough for its lease to run out, without knowing.
Stall ==
    /\ owner /= None
    /\ ~expired
    /\ stalls < MaxStalls
    /\ stalls' = stalls + 1
    /\ expired' = TRUE
    /\ UNCHANGED <<owner, finished, log, pc, view, crashes>>

Next ==
    \/ \E p \in Procs :
        \/ Claim(p) \/ Renew(p) \/ Close(p) \/ Crash(p)
        \/ \E t \in Tasks : Start(p, t) \/ \E ok \in BOOLEAN : Finish(p, t, ok)
    \/ Stall

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* What must always hold. *)

\* Only the process holding the run writes its transitions.
WritesByHolder ==
    \A i \in 1..Len(log) : log[i].writer = log[i].holder

\* A task's attempts are recorded in order, never an older one after a newer.
AttemptsInOrder ==
    \A i, j \in 1..Len(log) :
        (i < j /\ log[i].task = log[j].task) => log[i].attempt <= log[j].attempt

\* Nothing is recorded for a task after it finished.
FinishedStays ==
    \A i, j \in 1..Len(log) :
        (i < j /\ log[i].task = log[j].task) => log[i].state \notin {"done", "failed"}

\* Errors never go past the retries plus the last one that fails the task.
RetriesKept ==
    \A t \in Tasks : Errors(t) <= MaxRetries + 1

\* A closed run has every task finished in the store.
ClosedMeansFinished ==
    finished => \A t \in Tasks : Last(t).state \in {"done", "failed"}

TypeOK ==
    /\ owner \in Procs \cup {None}
    /\ pc \in [Procs -> {"idle", "driving"}]
=============================================================================
