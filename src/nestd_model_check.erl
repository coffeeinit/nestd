%% Exhaustive BFS model checker for the ownership / epoch /
%% acked-write invariants in spec/nestd.tla (which mirrors
%% src/nestd_logic.erl handle/2). Used when TLC is not available
%% (scripts/verify-tla.sh prefers real TLC when java + tla2tools.jar
%% are present). This is a bounded check, not a proof for unbounded
%% parameters: bounds are reported in the result stats.
%%
%% State per cell mirrors the TLA variables:
%%   {Phase, Epoch, Owner, Pending, Proven, Released,
%%    Alarm, AlarmFired, Resident, ShedTotal, Now}
%% Pending/Proven/Released are bitmasks over message ids. Message ids
%% are single-use (a fresh id per message, as in the acked-write
%% protocol): Message is enabled only for an id not in
%% pending/proven/released. spec/nestd.tla carries the same guard.
%% ShedTotal saturates at Cap+2: it only grows, no invariant reads
%% its exact value, and saturation keeps the state space finite
%% (the TLA model leaves it unbounded, which TLC also cannot finish
%% without a state constraint).
%%
%% check() runs two exhaustive searches:
%%   single cell at the spec/nestd.cfg bounds
%%     (2 nodes, 2 ids, cap 2, MaxTime 3, MaxEpoch 3), all actions;
%%   two cells, 2 ids each, with the orthogonal alarm/clock/pressure
%%     inputs abstracted away (checked exhaustively single-cell;
%%     they cannot affect ownership/epoch/output-gate), which is the
%%     part that exercises cross-cell ownership interaction.
%% check(Opts) runs one search with explicit bounds:
%%   #{nodes, ids, cap, max_time, max_epoch, cells,
%%     orthogonal => boolean(), max_states,
%%     variant => none | broken_release | broken_owner |
%%                broken_epoch | broken_hibernate}
%% A variant deliberately breaks one transition rule; a working
%% checker must report it. That is how the tests prove the explorer
%% actually checks, instead of vacuously passing.
%%
%% check/0,1 -> {ok, Stats} |
%%              {error, {invariant_violation, Name, Trace}} |
%%              {error, {state_space_too_large, MaxStates}}
%% Trace = [{Action, StateMap}] from Init to the violating state.
-module(nestd_model_check).
-export([check/0, check/1, invariants/0]).

-define(DEFAULT_MAX_STATES, 2000000).

invariants() ->
    [type_ok, ownership, epoch, output_gate, no_hibernate_with_pending,
     pending_phase, alarm, epoch_monotonic, release_without_proof,
     proven_monotonic, released_monotonic].

check() ->
    Single = #{nodes => 2, ids => 2, cap => 2, max_time => 3,
               max_epoch => 3, cells => 1, orthogonal => true},
    Multi = #{nodes => 2, ids => 2, cap => 2, max_time => 3,
              max_epoch => 3, cells => 2, orthogonal => false},
    case check(Single) of
        {ok, S1} ->
            case check(Multi) of
                {ok, S2} ->
                    {ok, #{states => maps:get(states, S1) +
                                      maps:get(states, S2),
                           transitions => maps:get(transitions, S1) +
                                          maps:get(transitions, S2),
                           single_cell => S1,
                           multi_cell => S2,
                           invariants => invariants()}};
                {error, _} = E -> E
            end;
        {error, _} = E -> E
    end.

check(Opts) when is_map(Opts) ->
    Cfg = #{nodes => maps:get(nodes, Opts, 2),
            ids => maps:get(ids, Opts, 2),
            cap => maps:get(cap, Opts, 2),
            max_time => maps:get(max_time, Opts, 3),
            max_epoch => maps:get(max_epoch, Opts, 3),
            cells => maps:get(cells, Opts, 1),
            orthogonal => maps:get(orthogonal, Opts, true),
            variant => maps:get(variant, Opts, none),
            max_states => maps:get(max_states, Opts,
                                   ?DEFAULT_MAX_STATES)},
    Init = list_to_tuple([initial_cell() ||
                             _ <- lists:seq(1, maps:get(cells, Cfg))]),
    case check_state(Init, Cfg) of
        ok ->
            BFS = #{queue => queue:in(Init, queue:new()),
                    seen => #{Init => root},
                    transitions => 0},
            bfs(BFS, Cfg);
        {violation, Name} ->
            {error, {invariant_violation, Name, [{init, state_map(Init)}]}}
    end.

initial_cell() ->
    {inactive, 0, none, 0, 0, 0, -1, false, 0, 0, 0}.

bfs(#{queue := Q, seen := Seen, transitions := Trans}, Cfg) ->
    case queue:out(Q) of
        {empty, _} ->
            {ok, #{states => maps:size(Seen),
                   transitions => Trans,
                   bounds => maps:without([max_states], Cfg),
                   invariants => invariants()}};
        {{value, State}, Q1} ->
            Successors = successors(State, Cfg),
            Step = lists:foldl(
                     fun(_Succ, {error, _} = E) -> E;
                        ({Action, Next}, {QAcc, SeenAcc, TAcc}) ->
                             case check_transition(State, Next) of
                                 {violation, Name} ->
                                     {error, violation(Name, State, Action,
                                                       Next, SeenAcc)};
                                 ok ->
                                     case maps:is_key(Next, SeenAcc) of
                                         %% Already state-checked when
                                         %% first discovered.
                                         true -> {QAcc, SeenAcc, TAcc + 1};
                                         false ->
                                             case check_state(Next, Cfg) of
                                                 {violation, Name} ->
                                                     {error, violation(Name, State,
                                                                       Action, Next,
                                                                       SeenAcc)};
                                                 ok ->
                                                     case maps:size(SeenAcc) >=
                                                          maps:get(max_states, Cfg) of
                                                         true ->
                                                             {error, {state_space_too_large,
                                                                      maps:get(max_states, Cfg)}};
                                                         false ->
                                                             {queue:in(Next, QAcc),
                                                              SeenAcc#{Next => {State, Action}},
                                                              TAcc + 1}
                                                     end
                                             end
                                     end
                             end
                     end, {Q1, Seen, Trans}, Successors),
            case Step of
                {error, _} = E -> E;
                {Q2, Seen2, Trans2} ->
                    bfs(#{queue => Q2, seen => Seen2,
                          transitions => Trans2}, Cfg)
            end
    end.

violation(Name, From, Action, To, Seen) ->
    Trace = trace(From, Seen) ++ [{Action, state_map(To)}],
    {invariant_violation, Name, Trace}.

trace(State, Seen) ->
    case maps:get(State, Seen) of
        root -> [{init, state_map(State)}];
        {Prev, Action} -> trace(Prev, Seen) ++ [{Action, state_map(State)}]
    end.

state_map(State) ->
    #{cells => [cell_map(C) || C <- tuple_to_list(State)]}.

cell_map({Phase, Epoch, Owner, Pending, Proven, Released,
          Alarm, AlarmFired, Resident, Shed, Now}) ->
    #{phase => Phase, epoch => Epoch, owner => Owner,
      pending => mask_ids(Pending), proven => mask_ids(Proven),
      released => mask_ids(Released), alarm => Alarm,
      alarm_fired => AlarmFired, resident => Resident,
      shed_total => Shed, now => Now}.

mask_ids(Mask) ->
    [I || I <- lists:seq(1, 30), Mask band (1 bsl (I - 1)) =/= 0].

%% ---- invariants -----------------------------------------------------

check_state(State, Cfg) ->
    Cells = tuple_to_list(State),
    Checks = [fun() -> check_cell(C, Cfg) end || C <- Cells],
    first_violation(Checks).

first_violation([]) -> ok;
first_violation([F | Rest]) ->
    case F() of
        ok -> first_violation(Rest);
        {violation, _} = V -> V
    end.

check_cell({Phase, Epoch, Owner, Pending, Proven, Released,
            Alarm, AlarmFired, Resident, Shed, Now}, Cfg) ->
    Cap = maps:get(cap, Cfg),
    MaxTime = maps:get(max_time, Cfg),
    MaxEpoch = maps:get(max_epoch, Cfg),
    Nodes = maps:get(nodes, Cfg),
    IdMask = (1 bsl maps:get(ids, Cfg)) - 1,
    TypeOk = lists:member(Phase, [inactive, restoring, resident,
                                  cleaning, fenced])
        andalso Epoch >= 0 andalso Epoch =< MaxEpoch
        andalso (Owner =:= none orelse
                 (is_integer(Owner) andalso Owner >= 1
                  andalso Owner =< Nodes))
        andalso (Pending band (bnot IdMask)) =:= 0
        andalso (Proven band (bnot IdMask)) =:= 0
        andalso (Released band (bnot IdMask)) =:= 0
        andalso Alarm >= -1 andalso Alarm =< MaxTime
        andalso Resident >= 0 andalso Resident =< Cap + 2
        andalso Shed >= 0 andalso Now >= 0 andalso Now =< MaxTime,
    Ownership = case Phase of
                    inactive -> Owner =:= none;
                    fenced -> true;
                    _ -> Owner =/= none
                end,
    EpochOk = Phase =/= resident orelse Epoch >= 1,
    OutputGate = (Released band (bnot Proven)) =:= 0
        andalso (Pending band Released) =:= 0,
    NoHibernate = Phase =/= cleaning orelse Pending =:= 0,
    PendingPhase = Pending =:= 0 orelse
                   Phase =:= resident orelse Phase =:= fenced,
    AlarmOk = (not AlarmFired) orelse Alarm =:= -1,
    Checks = [{type_ok, TypeOk}, {ownership, Ownership},
              {epoch, EpochOk}, {output_gate, OutputGate},
              {no_hibernate_with_pending, NoHibernate},
              {pending_phase, PendingPhase}, {alarm, AlarmOk}],
    case [Name || {Name, false} <- Checks] of
        [] -> ok;
        [Name | _] -> {violation, Name}
    end.

%% Transition invariants, checked on every BFS edge (per moved cell).
check_transition({A}, {B}) -> check_edge(A, B);
check_transition(From, To) ->
    check_edges(tuple_to_list(From), tuple_to_list(To)).

check_edges([], []) -> ok;
check_edges([A | As], [B | Bs]) ->
    case check_edge(A, B) of
        ok -> check_edges(As, Bs);
        {violation, _} = V -> V
    end.

check_edge({_P1, Epoch1, _O1, _Pe1, Proven1, Released1, _, _, _, _, _},
           {_P2, Epoch2, _O2, _Pe2, Proven2, Released2, _, _, _, _, _}) ->
    NewlyReleased = Released2 band (bnot Released1),
    NewlyProven = Proven2 band (bnot Proven1),
    Checks = [{epoch_monotonic, Epoch2 >= Epoch1},
              {release_without_proof,
               (NewlyReleased band (bnot NewlyProven)) =:= 0},
              {proven_monotonic, (Proven1 band (bnot Proven2)) =:= 0},
              {released_monotonic,
               (Released1 band (bnot Released2)) =:= 0}],
    case [Name || {Name, false} <- Checks] of
        [] -> ok;
        [Name | _] -> {violation, Name}
    end.

%% ---- transitions (mirror spec/nestd.tla Next) -----------------------
%% Identity successors (restored self-loop, alarm_set to the same
%% value, resident_count to the same value, pressure once shed_total
%% is saturated) are pruned: they add no reachable state.

successors(State, Cfg) ->
    Cells = tuple_to_list(State),
    lists:append(
      [[{ {cell, I, Action},
          list_to_tuple(replace_nth(I, Next, Cells)) }
        || {Action, Next} <- cell_successors(Cell, Cfg), Next =/= Cell]
       || {I, Cell} <- lists:enumerate(Cells)]).

replace_nth(1, Value, [_ | Rest]) -> [Value | Rest];
replace_nth(N, Value, [Head | Rest]) -> [Head | replace_nth(N - 1, Value, Rest)].

cell_successors(Cell, Cfg) ->
    {Phase, Epoch, Owner, Pending, Proven, Released,
     Alarm, AlarmFired, Resident, Shed, Now} = Cell,
    Variant = maps:get(variant, Cfg),
    Nodes = maps:get(nodes, Cfg),
    Ids = maps:get(ids, Cfg),
    Cap = maps:get(cap, Cfg),
    MaxTime = maps:get(max_time, Cfg),
    MaxEpoch = maps:get(max_epoch, Cfg),
    Set = fun(Changes) -> apply_changes(Cell, Changes) end,
    Activate = case Phase of
                   inactive ->
                       [{{activate, N},
                         Set([{phase, restoring},
                              {owner, case Variant of
                                          broken_owner -> none;
                                          _ -> N
                                      end}])}
                        || N <- lists:seq(1, Nodes)];
                   _ -> []
               end,
    CasOk = case Phase of
                restoring when Epoch < MaxEpoch ->
                    [{cas_ok,
                      Set([{phase, resident},
                           {epoch, case Variant of
                                       broken_epoch -> 0;
                                       _ -> E
                                   end}])}
                     || E <- lists:seq(Epoch + 1, MaxEpoch)];
                _ -> []
            end,
    CasConflict = case Phase of
                      restoring ->
                          [{cas_conflict,
                            Set([{phase, inactive}, {owner, none}])}];
                      _ -> []
                  end,
    Message = case Phase of
                  resident ->
                      [{ {message, I},
                         Set([{pending, Pending bor Bit}] ++
                             case Variant of
                                 broken_release ->
                                     [{released, Released bor Bit}];
                                 _ -> []
                             end) }
                       || I <- lists:seq(1, Ids),
                          Bit <- [1 bsl (I - 1)],
                          (Pending bor Proven bor Released) band Bit =:= 0];
                  _ -> []
              end,
    WriteProven = case Phase of
                      resident ->
                          [{ {write_proven, I},
                             Set([{pending, Pending band (bnot Bit)},
                                  {proven, Proven bor Bit},
                                  {released, Released bor Bit}]) }
                           || I <- lists:seq(1, Ids),
                              Bit <- [1 bsl (I - 1)],
                              Pending band Bit =/= 0];
                      _ -> []
                  end,
    Idle = case Phase of
               resident when Pending =:= 0 orelse
                             Variant =:= broken_hibernate ->
                   [{idle_timeout, Set([{phase, cleaning}])}];
               _ -> []
           end,
    Cleaned = case Phase of
                  cleaning ->
                      [{cleaned, Set([{phase, inactive}, {owner, none}])}];
                  _ -> []
              end,
    Fence = case Phase of
                fenced -> [];
                _ -> [{fence, Set([{phase, fenced}])}]
            end,
    Orthogonal = case maps:get(orthogonal, Cfg) of
                     false -> [];
                     true ->
                         AlarmSet = [{{alarm_set, At},
                                      Set([{alarm, At},
                                           {alarm_fired, false}])}
                                     || At <- lists:seq(0, MaxTime)],
                         Tick = case Alarm =/= -1 andalso Now >= Alarm of
                                    true ->
                                        [{tick, Set([{alarm, -1},
                                                     {alarm_fired, true}])}];
                                    false -> []
                                end,
                         Advance = case Now < MaxTime of
                                       true ->
                                           [{advance_time,
                                             Set([{now, Now + 1}])}];
                                       false -> []
                                   end,
                         ResidentCount =
                             [{{resident_count, N}, Set([{resident, N}])}
                              || N <- lists:seq(0, Cap + 2)],
                         Pressure = case Resident > Cap of
                                        true ->
                                            [{pressure,
                                              Set([{shed_total,
                                                    min(Shed + Resident - Cap,
                                                        Cap + 2)}])}];
                                        false -> []
                                    end,
                         AlarmSet ++ Tick ++ Advance ++
                             ResidentCount ++ Pressure
                 end,
    _ = {Owner, AlarmFired},
    Activate ++ CasOk ++ CasConflict ++ Message ++ WriteProven ++
        Idle ++ Cleaned ++ Fence ++ Orthogonal.

apply_changes(Cell, Changes) ->
    lists:foldl(fun({K, V}, Acc) -> setelement(field_index(K), Acc, V) end,
                Cell, Changes).

field_index(phase) -> 1;
field_index(epoch) -> 2;
field_index(owner) -> 3;
field_index(pending) -> 4;
field_index(proven) -> 5;
field_index(released) -> 6;
field_index(alarm) -> 7;
field_index(alarm_fired) -> 8;
field_index(resident) -> 9;
field_index(shed_total) -> 10;
field_index(now) -> 11.
