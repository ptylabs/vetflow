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

   Tasks in `Approved` wait for a person once an attempt succeeds. Anyone may
   queue a decision on a waiting task in the `controls` table, `requests`
   here, and the process holding the run applies it if the task still waits:
   an approval makes it verified, and a rejection runs it again while its
   rejections allow and fails it after. When only waiting tasks are left the
   process gives the run up, and a later claim picks it up again.

   `Parent` spawns one of `Children` each time an attempt succeeds, as
   `ctx.spawn` does, and the child is recorded together with that success. It
   starts once the parent is verified or done. When a person rejects the
   parent, the child is withdrawn before anything else starts, and the next
   attempt spawns another one.

   A task may be what brings its process down. From `MaxLost` interruptions in a
   row on, each one counts as an error, as when a daemon resumes the run. Steps,
   which start that count again, are not modelled.

   With `Fenced` true, a write happens only while the writer still holds the
   run, as the store checks in the same transaction. Run.cfg checks that. With
   it false, writes do not look at the lease, as before that check existed,
   and RunBroken.cfg shows TLC reopening a finished task within ten steps. *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Procs,       \* processes that may drive the run
    Tasks,       \* tasks of the run, with no dependencies but on `Parent`
    Parent,      \* the task that spawns others, or 0
    Children,    \* the tasks it can spawn, lowest first
    MaxRetries,  \* retries after an error, as in `Task::retries`
    MaxLost,     \* interruptions in a row from which on they count, `MAX_LOST`
    MaxCrashes,  \* bounds on crashes and stalls, to keep the model finite
    MaxStalls,
    Approved,      \* tasks that wait for a person, as with `Task::approve`
    MaxRejections, \* rejections that run a task again, as with `OnReject::Repair`
    MaxRequests,   \* bound on decisions people send, to keep the model finite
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
    stalls,
    requests,  \* decisions queued and not taken yet, oldest first
    asked      \* how many decisions people sent

vars == <<owner, expired, finished, log, pc, view, crashes, stalls, requests, asked>>

Final == {"done", "failed", "verified", "skipped"}
Succeeded == {"done", "verified"}

\* One row of the transitions table. `holder` is who held the lease when the
\* row was written, kept only to state the invariants.
Row(t, a, s, cause, p) ==
    [task |-> t, attempt |-> a, state |-> s, cause |-> cause,
     writer |-> p, holder |-> owner]

Unknown == [state |-> "unknown", attempt |-> 0, errors |-> 0, rejections |-> 0]

Init ==
    /\ owner = None
    /\ expired = FALSE
    /\ finished = FALSE
    \* The run is created with every task pending, except those not spawned.
    /\ log = [i \in 1..Cardinality(Tasks \ Children) |->
                Row(CHOOSE t \in Tasks \ Children :
                        Cardinality({u \in Tasks \ Children : u < t}) = i - 1,
                    0, "pending", "created", None)]
    /\ pc = [p \in Procs |-> "idle"]
    /\ view = [p \in Procs |-> [t \in Tasks |-> Unknown]]
    /\ crashes = 0
    /\ stalls = 0
    /\ requests = <<>>
    /\ asked = 0

Rows(t) == {i \in 1..Len(log) : log[i].task = t}
Absent(t) == Rows(t) = {}
Last(t) == IF Absent(t)
           THEN [task |-> t, attempt |-> 0, state |-> "absent", cause |-> "none",
                 writer |-> None, holder |-> None]
           ELSE log[CHOOSE i \in Rows(t) : \A j \in Rows(t) : j <= i]
Errors(t) == Cardinality({i \in Rows(t) : log[i].cause \in {"error", "killed"}})
\* How many times in a row the process died while the task ran.
Interruptions(t) == Cardinality({i \in Rows(t) :
    /\ log[i].cause \in {"interrupted", "killed"}
    /\ \A j \in Rows(t) :
        j > i => log[j].cause \in {"started", "interrupted", "killed"}})
Rejections(t) == Cardinality({i \in Rows(t) : log[i].cause = "rejected"})

\* A write to the transitions table by process p. Fenced, it only happens
\* while p holds the lease, and otherwise p finds out it lost the run.
CanWrite(p) == ~Fenced \/ owner = p

LoseRun(p) ==
    /\ pc' = [pc EXCEPT ![p] = "idle"]
    /\ view' = [view EXCEPT ![p] = [t \in Tasks |-> Unknown]]

\* The child the next success of the parent spawns.
NextChild == CHOOSE c \in Children :
                /\ Absent(c)
                /\ \A other \in Children : Absent(other) => c <= other

\* Children p remembers from an attempt of the parent that did not succeed.
\* They are withdrawn at the start of the next step, before any launch.
Stale(p) == {c \in Children :
                /\ view[p][c].state = "pending"
                /\ view[p][Parent].state \notin Succeeded \cup {"waiting"}}

\* `Engine::resume`: take a free or expired lease and read every task's last
\* transition. A task that was running when its process died gets a pending
\* row and starts again with a new attempt, keeping the errors it had. After
\* too many in a row that counts as one more, which may fail the task.
Claim(p) ==
    /\ pc[p] = "idle"
    /\ ~finished
    /\ owner = None \/ expired
    /\ owner' = p
    /\ expired' = FALSE
    /\ pc' = [pc EXCEPT ![p] = "driving"]
    /\ LET wasRunning == {t \in Tasks : Last(t).state = "running"}
           counts(t) == t \in wasRunning /\ Interruptions(t) + 1 >= MaxLost
           next(t) == IF counts(t) /\ Errors(t) >= MaxRetries THEN "failed" ELSE "pending"
           cause(t) == IF counts(t) THEN "killed" ELSE "interrupted"
           order == CHOOSE f \in [1..Cardinality(wasRunning) -> wasRunning] :
                        \A i, j \in DOMAIN f : i < j => f[i] < f[j]
       IN /\ log' = log \o [i \in 1..Cardinality(wasRunning) |->
                              [Row(order[i], Last(order[i]).attempt, next(order[i]),
                                   cause(order[i]), p) EXCEPT !.holder = p]]
          /\ view' = [view EXCEPT ![p] = [t \in Tasks |->
                [state |-> IF t \in wasRunning THEN next(t) ELSE Last(t).state,
                 attempt |-> Last(t).attempt,
                 errors |-> IF counts(t) THEN Errors(t) + 1 ELSE Errors(t),
                 rejections |-> Rejections(t)]]]
    /\ UNCHANGED <<finished, crashes, stalls, requests, asked>>

\* `keep_lease`: renewing works while the row still names p, even after it
\* expired. If another process took the run, p stops driving it.
Renew(p) ==
    /\ pc[p] = "driving"
    /\ IF owner = p
       THEN /\ expired' = FALSE
            /\ UNCHANGED <<pc, view>>
       ELSE /\ LoseRun(p)
            /\ UNCHANGED expired
    /\ UNCHANGED <<owner, finished, log, crashes, stalls, requests, asked>>

\* `launch_body`: a pending task starts its next attempt.
Start(p, t) ==
    /\ pc[p] = "driving"
    /\ view[p][t].state = "pending"
    /\ Stale(p) = {}
    /\ t \in Children => view[p][Parent].state \in Succeeded
    /\ IF CanWrite(p)
       THEN LET a == view[p][t].attempt + 1
            IN /\ log' = Append(log, Row(t, a, "running", "started", p))
               /\ view' = [view EXCEPT ![p][t].state = "running",
                                       ![p][t].attempt = a]
               /\ UNCHANGED pc
       ELSE /\ LoseRun(p)
            /\ UNCHANGED log
    /\ UNCHANGED <<owner, expired, finished, crashes, stalls, requests, asked>>

\* `finish`: the attempt ends, well or with an error. An error leaves the task
\* pending while it has retries left, and fails it after that. A good output
\* of a task in `Approved` waits for a person. What the parent spawned goes in
\* with its success, in one transaction.
Finish(p, t, ok) ==
    /\ pc[p] = "driving"
    /\ view[p][t].state = "running"
    /\ IF CanWrite(p)
       THEN LET a == view[p][t].attempt
                e == view[p][t].errors
                next == IF ok THEN (IF t \in Approved THEN "waiting" ELSE "done")
                        ELSE IF e < MaxRetries THEN "pending" ELSE "failed"
                ended == Row(t, a, next, IF ok THEN "ok" ELSE "error", p)
                after == [view EXCEPT ![p][t].state = next,
                                      ![p][t].errors = IF ok THEN e ELSE e + 1]
            IN /\ IF ok /\ t = Parent
                  THEN /\ log' = log \o <<ended, Row(NextChild, 0, "pending", "spawned", p)>>
                       /\ view' = [after EXCEPT ![p][NextChild].state = "pending"]
                  ELSE /\ log' = Append(log, ended)
                       /\ view' = after
               /\ UNCHANGED pc
       ELSE /\ LoseRun(p)
            /\ UNCHANGED log
    /\ UNCHANGED <<owner, expired, finished, crashes, stalls, requests, asked>>

\* `withdraw_spawned`: a child of a parent that did not succeed after all is
\* set aside. It is a write of its own, so a crash may come before it, and
\* whoever resumes the run does it then.
Withdraw(p, c) ==
    /\ pc[p] = "driving"
    /\ c \in Stale(p)
    /\ IF CanWrite(p)
       THEN /\ log' = Append(log, Row(c, 0, "skipped", "withdrawn", p))
            /\ view' = [view EXCEPT ![p][c].state = "skipped"]
            /\ UNCHANGED pc
       ELSE /\ LoseRun(p)
            /\ UNCHANGED log
    /\ UNCHANGED <<owner, expired, finished, crashes, stalls, requests, asked>>

\* A person sends a decision on a task that waits in the store, as
\* `vetflow approve` and `vetflow reject` check. The task may have moved on
\* by the time the decision is taken.
Ask(t, d) ==
    /\ asked < MaxRequests
    /\ Last(t).state = "waiting"
    /\ requests' = Append(requests, [task |-> t, decision |-> d])
    /\ asked' = asked + 1
    /\ UNCHANGED <<owner, expired, finished, log, pc, view, crashes, stalls>>

\* `take_controls` and `decide`: the holder takes the oldest request and
\* applies it if the task waits, and drops it otherwise. The engine takes a
\* request and records its effect in two writes, and a crash between them
\* loses the request. That window is a documented limit and is not modelled.
Decide(p) ==
    /\ pc[p] = "driving"
    /\ requests /= <<>>
    /\ IF CanWrite(p)
       THEN LET r == Head(requests)
                t == r.task
                waits == view[p][t].state = "waiting"
                n == view[p][t].rejections
                next == IF r.decision = "approve" THEN "verified"
                        ELSE IF n < MaxRejections THEN "pending" ELSE "failed"
                cause == IF r.decision = "approve" THEN "approved" ELSE "rejected"
            IN /\ requests' = Tail(requests)
               /\ IF waits
                  THEN /\ log' = Append(log, Row(t, view[p][t].attempt, next, cause, p))
                       /\ view' = [view EXCEPT ![p][t].state = next,
                                               ![p][t].rejections =
                                                   IF cause = "rejected" THEN n + 1 ELSE n]
                  ELSE UNCHANGED <<log, view>>
               /\ UNCHANGED pc
       ELSE /\ LoseRun(p)
            /\ UNCHANGED <<log, requests>>
    /\ UNCHANGED <<owner, expired, finished, crashes, stalls, asked>>

\* `wait_for_people`: only waiting tasks are left, and what they spawned, so
\* the holder gives the run up until someone decides. Releasing only works while it holds it.
Release(p) ==
    /\ pc[p] = "driving"
    /\ requests = <<>>
    /\ \A t \in Tasks :
        \/ view[p][t].state \in Final \cup {"waiting", "absent"}
        \/ t \in Children /\ view[p][Parent].state = "waiting"
    /\ \E t \in Tasks : view[p][t].state = "waiting"
    /\ IF owner = p
       THEN /\ owner' = None
            /\ expired' = FALSE
       ELSE UNCHANGED <<owner, expired>>
    /\ LoseRun(p)
    /\ UNCHANGED <<finished, log, crashes, stalls, requests, asked>>

\* `close`: once every task has finished, the holder deletes the lease row,
\* which only works while the row still names it.
Close(p) ==
    /\ pc[p] = "driving"
    /\ \A t \in Tasks : view[p][t].state \in Final \cup {"absent"}
    /\ IF owner = p
       THEN /\ finished' = TRUE
            /\ owner' = None
       ELSE UNCHANGED <<finished, owner>>
    /\ LoseRun(p)
    /\ UNCHANGED <<expired, log, crashes, stalls, requests, asked>>

\* The process dies and forgets everything. Its lease runs out later.
Crash(p) ==
    /\ pc[p] = "driving"
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ LoseRun(p)
    /\ expired' = (owner = p \/ expired)
    /\ UNCHANGED <<owner, finished, log, stalls, requests, asked>>

\* The holder stops long enough for its lease to run out, without knowing.
Stall ==
    /\ owner /= None
    /\ ~expired
    /\ stalls < MaxStalls
    /\ stalls' = stalls + 1
    /\ expired' = TRUE
    /\ UNCHANGED <<owner, finished, log, pc, view, crashes, requests, asked>>

Next ==
    \/ \E p \in Procs :
        \/ Claim(p) \/ Renew(p) \/ Close(p) \/ Crash(p) \/ Decide(p) \/ Release(p)
        \/ \E t \in Tasks : Start(p, t) \/ \E ok \in BOOLEAN : Finish(p, t, ok)
        \/ \E c \in Children : Withdraw(p, c)
    \/ \E t \in Approved, d \in {"approve", "reject"} : Ask(t, d)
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
        (i < j /\ log[i].task = log[j].task) => log[i].state \notin Final

\* A person's decision is recorded only right after its task started to wait,
\* so a late or repeated decision changes nothing.
DecisionsFollowWaiting ==
    \A j \in 1..Len(log) :
        log[j].cause \in {"approved", "rejected"} =>
            \E i \in 1..(j - 1) :
                /\ log[i].task = log[j].task
                /\ log[i].state = "waiting"
                /\ \A k \in (i + 1)..(j - 1) : log[k].task /= log[j].task

\* Rejections never go past the ones allowed plus the last one that fails it.
RejectionsKept ==
    \A t \in Tasks : Rejections(t) <= MaxRejections + 1

\* Errors never go past the retries plus the last one that fails the task.
RetriesKept ==
    \A t \in Tasks : Errors(t) <= MaxRetries + 1

\* A task that brings its process down is not tried for ever.
InterruptionsEnd ==
    \A t \in Tasks : Interruptions(t) <= MaxLost + MaxRetries

\* A closed run has every task finished in the store.
ClosedMeansFinished ==
    finished => \A t \in Tasks : Last(t).state \in Final \cup {"absent"}

\* Whenever the parent has an output, exactly one child belongs to it, so
\* neither a crash nor a rejection loses what it spawned or doubles it.
OneChildPerSuccess ==
    (Children /= {} /\ Last(Parent).state \in Succeeded \cup {"waiting"}) =>
        Cardinality({c \in Children : Last(c).state \notin {"absent", "skipped"}}) = 1

\* A child starts only once its parent succeeded for good.
ChildrenWaitForParent ==
    \A j \in 1..Len(log) :
        (log[j].task \in Children /\ log[j].state = "running") =>
            \E i \in 1..(j - 1) : log[i].task = Parent /\ log[i].state \in Succeeded

TypeOK ==
    /\ owner \in Procs \cup {None}
    /\ pc \in [Procs -> {"idle", "driving"}]
=============================================================================
