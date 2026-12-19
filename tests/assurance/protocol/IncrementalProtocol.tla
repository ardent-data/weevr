------------------------------ MODULE IncrementalProtocol ------------------------------
(*****************************************************************************************)
(* One thread with an incremental watermark load, one Delta source, one Delta target.    *)
(*                                                                                       *)
(* A run's steps and the engine code each one stands for (packages/weevr/src/weevr/):    *)
(*   Start   engine/executor.py _load_watermark_state + _reconcile_stamped_hwm:          *)
(*           read the state store; prefer a newer HWM stamped in the target's commit.    *)
(*   Capture operations/readers.py: filter by the prior HWM at one pinned Delta version, *)
(*           then the new HWM (max of the filtered rows).                                *)
(*   Write   engine/executor.py _write_standard: append or merge; an append commit       *)
(*           carries the new HWM as a stamp.                                             *)
(*   Save    engine/executor.py _persist_watermark: write the HWM to the state store.    *)
(*   Export  engine/executor.py _write_exports: deliver the run's rows.                  *)
(*                                                                                       *)
(* The docs this encodes (docs/concepts/idempotency.md, docs/guides/exports.md):         *)
(*   "Each run processes a non-overlapping window, so rerunning over an unchanged        *)
(*   source writes nothing again"; after a failed state save "the next run finds the     *)
(*   newer value in the target's commit history and continues from it"; exports run     *)
(*   "after the primary write, watermark persistence, and post-write assertions".        *)
(*                                                                                       *)
(* Between any two steps the source may receive a commit and another writer may commit   *)
(* to the target; a run may stop (fail) after the steps in CrashPoints. Platform         *)
(* assumptions are constants, so relaxing one is a scenario.                             *)
(*                                                                                       *)
(* Not modelled: source updates and deletes, a manual reset under clock skew, the state  *)
(* store's own target commits, cache eviction, CDC windows.                              *)
(*****************************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Pinned,         \* the write reads exactly the rows the capture saw (one Delta version)
    Ordering,       \* "strict": each source row's watermark above all earlier ones;
                    \* "ties": equal values allowed; "late": any value
    Inclusive,      \* watermark_inclusive: rows at the stored HWM are read again
    WriteMode,      \* "append" or "merge"
    StampRecovery,  \* an append commit carries the HWM and the next run recovers it
    Skew,           \* largest gap between the storage commit clock and the driver clock
    HistoryLimit,   \* how many of the target's latest commits the recovery scans
    MaxForeign,     \* commits other writers may make to the target
    Instances,      \* runs of the thread that may overlap (1 = one at a time)
    MaxCommits,     \* source commits (one row each)
    MaxRuns,        \* runs started, all instances together
    CrashPoints,    \* after which steps a run may stop: subset of
                    \* {"loaded", "captured", "written", "saved"}
    CheckExports    \* whether ExportsComplete is checked

NONE == 0                                   \* no HWM; watermark values start at 1
Runs == 1..Instances
Rows == 1..MaxCommits
Max(S) == CHOOSE x \in S : \A y \in S : y <= x

VARIABLES
    source,    \* source[r]: watermark value of row r (row r arrives in commit r)
    copies,    \* copies[r]: how many times row r is in the target
    commits,   \* target commit log: [stamp |-> stamped HWM or NONE, at |-> storage time]
    store,     \* state store: [hwm |-> HWM or NONE, at |-> driver time of the save]
    now,       \* driver clock
    exported,  \* rows some export has delivered
    started, foreign,
    step, prior, seen, hwm, wrote          \* each run's locals, lost when it stops

vars == <<source, copies, commits, store, now, exported, started, foreign,
          step, prior, seen, hwm, wrote>>

\* The rows 1..n the filter selects after the HWM h (NONE: the first run reads everything).
Selected(h, n) == { r \in 1..n :
                      IF h = NONE THEN TRUE
                      ELSE IF Inclusive THEN source[r] >= h ELSE source[r] > h }

\* What Start resolves: the stored HWM, or a newer one stamped in a recent target commit.
Window == LET n == Len(commits) IN (IF n > HistoryLimit THEN n - HistoryLimit + 1 ELSE 1)..n
Stamped == { i \in Window : commits[i].stamp # NONE }
Newest == IF Stamped = {} THEN 0 ELSE Max(Stamped)
UseStamp == /\ StampRecovery /\ WriteMode = "append" /\ Newest # 0
            /\ \/ store.hwm = NONE
               \/ (commits[Newest].at > store.at /\ commits[Newest].stamp > store.hwm)
Resolved == IF UseStamp THEN commits[Newest].stamp ELSE store.hwm
TargetHasRows == \E r \in Rows : copies[r] > 0
\* An append target with rows but no stored or stamped HWM fails before reading.
Unseeded == /\ StampRecovery /\ WriteMode = "append"
            /\ store.hwm = NONE /\ Newest = 0 /\ TargetHasRows

Init ==
    /\ source = <<>>
    /\ copies = [r \in Rows |-> 0]
    /\ commits = <<>>
    /\ store = [hwm |-> NONE, at |-> 0]
    /\ now = 0
    /\ exported = {}
    /\ started = 0 /\ foreign = 0
    /\ step = [i \in Runs |-> "idle"]
    /\ prior = [i \in Runs |-> NONE]
    /\ seen = [i \in Runs |-> 0]
    /\ hwm = [i \in Runs |-> NONE]
    /\ wrote = [i \in Runs |-> {}]

NextValues ==
    LET last == IF Len(source) = 0 THEN 0 ELSE source[Len(source)] IN
    CASE Ordering = "strict" -> {last + 1}
      [] Ordering = "ties"   -> IF last = 0 THEN {1} ELSE {last, last + 1}
      [] Ordering = "late"   -> 1..MaxCommits

SourceCommit ==
    /\ Len(source) < MaxCommits
    /\ \E v \in NextValues : source' = Append(source, v)
    /\ UNCHANGED <<copies, commits, store, now, exported, started, foreign,
                   step, prior, seen, hwm, wrote>>

ForeignCommit ==
    /\ foreign < MaxForeign
    /\ foreign' = foreign + 1
    /\ commits' = Append(commits, [stamp |-> NONE, at |-> now])
    /\ UNCHANGED <<source, copies, store, now, exported, started, step, prior, seen, hwm, wrote>>

Start(i) ==
    /\ step[i] = "idle" /\ started < MaxRuns
    /\ started' = started + 1
    /\ IF Unseeded
       THEN UNCHANGED <<step, prior>>
       ELSE /\ step' = [step EXCEPT ![i] = "loaded"]
            /\ prior' = [prior EXCEPT ![i] = Resolved]
    /\ now' = now + 1
    /\ UNCHANGED <<source, copies, commits, store, exported, foreign, seen, hwm, wrote>>

Capture(i) ==
    /\ step[i] = "loaded"
    /\ LET S == Selected(prior[i], Len(source)) IN
         hwm' = [hwm EXCEPT ![i] = IF S = {} THEN NONE ELSE Max({source[r] : r \in S})]
    /\ seen' = [seen EXCEPT ![i] = Len(source)]
    /\ step' = [step EXCEPT ![i] = "captured"]
    /\ now' = now + 1
    /\ UNCHANGED <<source, copies, commits, store, exported, started, foreign, prior, wrote>>

Write(i) ==
    /\ step[i] = "captured"
    /\ LET upto   == IF Pinned THEN seen[i] ELSE Len(source)
           batch  == Selected(prior[i], upto)
           first  == Len(commits) = 0
           stamp  == IF WriteMode = "append" /\ StampRecovery THEN hwm[i] ELSE NONE
       IN /\ wrote' = [wrote EXCEPT ![i] = batch]
          /\ copies' = [r \in Rows |->
                          IF first THEN (IF r \in batch THEN 1 ELSE 0)   \* a first write overwrites
                          ELSE IF r \in batch
                               THEN (IF WriteMode = "append" THEN copies[r] + 1 ELSE 1)
                               ELSE copies[r]]
          /\ IF batch = {} /\ ~first
             THEN commits' = commits                                  \* an empty append commits nothing
             ELSE \E d \in -Skew..Skew :
                    commits' = Append(commits, [stamp |-> stamp, at |-> now + d])
    /\ step' = [step EXCEPT ![i] = "written"]
    /\ now' = now + 1
    /\ UNCHANGED <<source, store, exported, started, foreign, prior, seen, hwm>>

Save(i) ==
    /\ step[i] = "written"
    /\ store' = IF hwm[i] # NONE THEN [hwm |-> hwm[i], at |-> now] ELSE store
    /\ step' = [step EXCEPT ![i] = "saved"]
    /\ now' = now + 1
    /\ UNCHANGED <<source, copies, commits, exported, started, foreign, prior, seen, hwm, wrote>>

Export(i) ==
    /\ step[i] = "saved"
    /\ exported' = exported \cup wrote[i]
    /\ step' = [step EXCEPT ![i] = "idle"]
    /\ now' = now + 1
    /\ UNCHANGED <<source, copies, commits, store, started, foreign, prior, seen, hwm, wrote>>

Stop(i) ==
    /\ step[i] \in CrashPoints
    /\ step' = [step EXCEPT ![i] = "idle"]
    /\ UNCHANGED <<source, copies, commits, store, now, exported, started, foreign,
                   prior, seen, hwm, wrote>>

Next ==
    \/ SourceCommit \/ ForeignCommit
    \/ \E i \in Runs : Start(i) \/ Capture(i) \/ Write(i) \/ Save(i) \/ Export(i) \/ Stop(i)

Spec == Init /\ [][Next]_vars

\* ------------------------------------------------------------------------- invariants
Idle == \A i \in Runs : step[i] = "idle"
\* Row r is behind the HWM the next run would resolve: no later run reads it again.
Behind(r) == Resolved # NONE /\ (IF Inclusive THEN source[r] < Resolved ELSE source[r] <= Resolved)

NoDuplicate == \A r \in Rows : copies[r] <= 1
NoSkip == Idle => \A r \in 1..Len(source) : Behind(r) => copies[r] >= 1
ExportsComplete ==
    CheckExports /\ Idle => \A r \in 1..Len(source) : (copies[r] >= 1 /\ Behind(r)) => r \in exported
=========================================================================================
