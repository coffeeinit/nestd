---------------------------- MODULE nestd ----------------------------
\* Formal model of one cell's pure decision core: src/nestd_logic.erl.
\* Each action mirrors one handle/2 clause (same guards, same state
\* changes). Effects returned by handle/2 are modelled only where they
\* carry a safety obligation: release_output (released/proven sets),
\* fire_alarm (alarmFired), shed_idle (shedTotal).
\*
\* Ownership: a cell is owned by at most one node. owner is set on
\* activate, cleared on CAS conflict and after cleaning, and retained
\* when fenced (faithful to nestd_logic: fence does not clear owner).
\* Epoch: assigned by the successful CAS, strictly increasing.
\* Output gate: an output is released only after its write is proven.
\* Alarm: fires only when due (now >= alarm), then clears.
\* Hibernation: cleaning is entered only with no pending outputs.

EXTENDS Naturals, FiniteSets

CONSTANTS Nodes,      \* set of node ids that may own the cell
          Ids,        \* set of message ids
          Cap,        \* resident cap (pressure threshold)
          MaxTime,    \* bound on the clock, for model checking
          MaxEpoch    \* bound on epochs, for model checking

None == "none"
Phases == {"inactive", "restoring", "resident", "cleaning", "fenced"}

VARIABLES phase,       \* one of Phases
          epoch,       \* ownership epoch, 0 before first CAS win
          owner,       \* node id or None
          pending,     \* ids processed but not yet write-proven
          proven,      \* ids whose write durability was proven
          released,    \* ids whose output was released
          alarm,       \* alarm time, -1 = none
          alarmFired,  \* TRUE after fire_alarm, until next alarm_set
          resident,    \* resident count on the node (pressure input)
          shedTotal,   \* total idle cells shed under pressure
          now          \* clock

vars == <<phase, epoch, owner, pending, proven, released,
          alarm, alarmFired, resident, shedTotal, now>>

TypeOK ==
    /\ phase \in Phases
    /\ epoch \in 0..MaxEpoch
    /\ owner \in Nodes \cup {None}
    /\ pending \subseteq Ids
    /\ proven \subseteq Ids
    /\ released \subseteq Ids
    /\ alarm \in -1..MaxTime
    /\ alarmFired \in BOOLEAN
    /\ resident \in 0..(Cap + 2)
    /\ shedTotal \in Nat
    /\ now \in 0..MaxTime

Init ==
    /\ phase = "inactive"
    /\ epoch = 0
    /\ owner = None
    /\ pending = {}
    /\ proven = {}
    /\ released = {}
    /\ alarm = -1
    /\ alarmFired = FALSE
    /\ resident = 0
    /\ shedTotal = 0
    /\ now = 0

\* handle: {activate, Node} from inactive -> restoring, owner := Node
Activate ==
    /\ phase = "inactive"
    /\ \E n \in Nodes : owner' = n
    /\ phase' = "restoring"
    /\ UNCHANGED <<epoch, pending, proven, released,
                   alarm, alarmFired, resident, shedTotal, now>>

\* handle: {cas_result, ok, Epoch} from restoring -> resident.
\* The CAS epoch is fresh: strictly greater than any previous epoch.
CasOk ==
    /\ phase = "restoring"
    /\ \E e \in (epoch + 1)..MaxEpoch : epoch' = e
    /\ phase' = "resident"
    /\ UNCHANGED <<owner, pending, proven, released,
                   alarm, alarmFired, resident, shedTotal, now>>

\* handle: {cas_result, conflict} from restoring -> inactive, no owner
CasConflict ==
    /\ phase = "restoring"
    /\ phase' = "inactive"
    /\ owner' = None
    /\ UNCHANGED <<epoch, pending, proven, released,
                   alarm, alarmFired, resident, shedTotal, now>>

\* handle: restored from restoring (claim_ownership effect, no change)
Restored ==
    /\ phase = "restoring"
    /\ UNCHANGED vars

\* handle: {message, Id} while resident -> pending grows.
\* Message ids are single-use (a fresh id per message): an id that was
\* already proven/released is never re-issued. Without this guard a
\* reused id would re-enter pending while still in released, breaking
\* OutputGateInvariant -- the BFS explorer in nestd_model_check found
\* exactly that against the weaker guard.
Message ==
    /\ phase = "resident"
    /\ \E id \in Ids \ (pending \cup proven \cup released) :
         pending' = pending \cup {id}
    /\ UNCHANGED <<phase, epoch, owner, proven, released,
                   alarm, alarmFired, resident, shedTotal, now>>

\* handle: {write_proven, Id} while resident. Output gate: release
\* happens in the same step as the durability proof, and only for an
\* id that was pending. Unknown ids are a no-op in the code.
WriteProven ==
    /\ phase = "resident"
    /\ \E id \in pending :
         /\ pending' = pending \ {id}
         /\ proven' = proven \cup {id}
         /\ released' = released \cup {id}
    /\ UNCHANGED <<phase, epoch, owner, alarm, alarmFired,
                   resident, shedTotal, now>>

\* handle: {alarm_set, At} in any phase
AlarmSet ==
    /\ \E at \in 0..MaxTime : alarm' = at
    /\ alarmFired' = FALSE
    /\ UNCHANGED <<phase, epoch, owner, pending, proven, released,
                   resident, shedTotal, now>>

\* handle: {tick, Now} with alarm set and due -> fire_alarm, clear
Tick ==
    /\ alarm # -1
    /\ now >= alarm
    /\ alarm' = -1
    /\ alarmFired' = TRUE
    /\ UNCHANGED <<phase, epoch, owner, pending, proven, released,
                   resident, shedTotal, now>>

AdvanceTime ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<phase, epoch, owner, pending, proven, released,
                   alarm, alarmFired, resident, shedTotal>>

\* handle: idle_timeout while resident with no pending -> cleaning.
\* With pending outputs the code refuses to hibernate (no-op clause),
\* so there is deliberately no IdleTimeout action for pending # {}.
IdleTimeout ==
    /\ phase = "resident"
    /\ pending = {}
    /\ phase' = "cleaning"
    /\ UNCHANGED <<epoch, owner, pending, proven, released,
                   alarm, alarmFired, resident, shedTotal, now>>

\* handle: cleaned from cleaning -> inactive, owner cleared
Cleaned ==
    /\ phase = "cleaning"
    /\ phase' = "inactive"
    /\ owner' = None
    /\ UNCHANGED <<epoch, pending, proven, released,
                   alarm, alarmFired, resident, shedTotal, now>>

\* handle: fence in any phase -> fenced (owner retained, as in code)
Fence ==
    /\ phase # "fenced"
    /\ phase' = "fenced"
    /\ UNCHANGED <<epoch, owner, pending, proven, released,
                   alarm, alarmFired, resident, shedTotal, now>>

\* handle: {resident_count, N}
ResidentCount ==
    /\ \E n \in 0..(Cap + 2) : resident' = n
    /\ UNCHANGED <<phase, epoch, owner, pending, proven, released,
                   alarm, alarmFired, shedTotal, now>>

\* handle: {pressure, Ratio} with resident > cap -> shed_idle effect
Pressure ==
    /\ resident > Cap
    /\ shedTotal' = shedTotal + (resident - Cap)
    /\ UNCHANGED <<phase, epoch, owner, pending, proven, released,
                   alarm, alarmFired, resident, now>>

Next ==
    \/ Activate \/ CasOk \/ CasConflict \/ Restored
    \/ Message \/ WriteProven
    \/ AlarmSet \/ Tick \/ AdvanceTime
    \/ IdleTimeout \/ Cleaned \/ Fence
    \/ ResidentCount \/ Pressure

Spec == Init /\ [][Next]_vars

\* ---- Invariants ----------------------------------------------------

\* Single owner: while restoring/resident/cleaning an owner is held;
\* inactive means no owner. (Fenced may retain the previous owner.)
OwnershipInvariant ==
    /\ (phase \in {"restoring", "resident", "cleaning"} => owner # None)
    /\ (phase = "inactive" => owner = None)

\* A resident cell always holds a CAS-issued epoch (>= 1).
EpochInvariant ==
    phase = "resident" => epoch >= 1

\* Output gate: nothing is released before its write is proven, and
\* nothing pending has been released yet.
OutputGateInvariant ==
    /\ released \subseteq proven
    /\ pending \cap released = {}

\* Never hibernate with unproven outputs.
NoHibernateWithPending ==
    phase = "cleaning" => pending = {}

\* Pending outputs exist only while resident (or fenced mid-flight).
PendingPhaseInvariant ==
    pending # {} => phase \in {"resident", "fenced"}

\* A fired alarm is cleared until re-armed.
AlarmInvariant ==
    alarmFired => alarm = -1

=============================================================================
