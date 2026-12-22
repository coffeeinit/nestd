# Nestd formal spec

`nestd.tla` models one cell's pure decision core (`src/nestd_logic.erl`,
`handle/2`). Every action mirrors one `handle/2` clause with the same guard
and state change; effects are modelled only where they carry a safety
obligation (`release_output`, `fire_alarm`, `shed_idle`).

## Invariants checked

- `TypeOK` — all variables stay in their domains.
- `OwnershipInvariant` — single owner: restoring/resident/cleaning implies an
  owner is held; inactive implies no owner. (Fenced retains the previous
  owner, faithful to the code: `fence` does not clear `owner`.)
- `EpochInvariant` — a resident cell holds a CAS-issued epoch (>= 1); the
  `CasOk` action only assigns epochs strictly greater than the previous one,
  so epochs are monotonic across re-activations.
- `OutputGateInvariant` — `released ⊆ proven` and no pending id has been
  released: output is released only in the step where its write is proven.
- `NoHibernateWithPending` — `cleaning` is entered only with `pending = {}`;
  there is deliberately no idle-timeout action while outputs are unproven.
- `PendingPhaseInvariant` — pending outputs exist only while resident
  (or fenced mid-flight).
- `AlarmInvariant` — a fired alarm is cleared until re-armed; `Tick` is
  enabled only when `now >= alarm`.

This is a safety spec. Liveness (an armed alarm eventually fires, a cleaning
cell eventually deactivates) needs fairness assumptions on `AdvanceTime`,
`Tick`, and `Cleaned` and is not claimed here.

## Running the check

```sh
scripts/verify-tla.sh
```

If a JRE and `tla2tools.jar` (https://github.com/tlaplus/tlaplus/releases,
via `$TLA2TOOLS_JAR`, `spec/tla2tools.jar`, or a `tlc` on PATH) are present,
the script runs real TLC against `nestd.cfg`. Otherwise it runs the
exhaustive BFS explorer in `src/nestd_model_check.erl`, which mirrors this
spec's actions/invariants: single cell at the `nestd.cfg` bounds, plus two
cells with the orthogonal alarm/clock/pressure inputs abstracted away. It
also checks that deliberately broken transition variants are detected, so a
vacuous pass is impossible. Bounded checking either way — not an unbounded
proof. Note the explorer saturates `shedTotal` (unbounded in the TLA model,
which TLC cannot finish without a state constraint; no invariant reads its
exact value), and message ids are single-use in both models.

`nestd.cfg` bounds the model for checking: 2 nodes, 2 message ids,
resident cap 2, clock and epoch bounded at 3. Raise the bounds for a deeper
check; state space grows quickly with `Ids` and `MaxTime`.
