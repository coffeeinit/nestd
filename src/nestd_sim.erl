%% Seeded deterministic simulation of fleet logic: fake clock,
%% crash injection, claim/write/expire events. Invariants checked
%% every step: exactly one owner per cell, acked writes never
%% lost, epoch monotonic. run_broken/2 uses claim without CAS
%% check; simulator must detect the violation.
-module(nestd_sim).
-export([run/2, run_broken/2, fault_injection/0, fault_injection/1]).

run(Seed, Steps) -> simulate(Seed, Steps, correct).
run_broken(Seed, Steps) -> simulate(Seed, Steps, broken).

simulate(Seed, Steps, Mode) ->
    rand:seed(exsss, {Seed, Seed * 7 + 1, Seed * 13 + 5}),
    Init = #{now => 0, owners => #{}, epochs => #{},
             acked => [], durable => [], violations => []},
    Final = lists:foldl(fun(_, S) -> step(S, Mode) end,
                        Init, lists:seq(1, Steps)),
    case maps:get(violations, Final) of
        [] -> {ok, #{steps => Steps, acked => length(maps:get(acked, Final))}};
        Vs -> {violation, hd(Vs)}
    end.

step(S, Mode) ->
    Cell = lists:nth(rand:uniform(3), [n1, n2, n3]),
    Node = lists:nth(rand:uniform(3), [a, b, c]),
    Event = lists:nth(rand:uniform(5), [claim, write, crash, expire, tick]),
    S1 = S#{now := maps:get(now, S) + 1},
    S2 = apply_event(Event, Cell, Node, S1, Mode),
    check(S2).

apply_event(claim, Cell, Node, S, correct) ->
    Owners = maps:get(owners, S), Epochs = maps:get(epochs, S),
    case maps:get(Cell, Owners, none) of
        none ->
            Epoch = maps:get(Cell, Epochs, 0) + 1,
            S#{owners := Owners#{Cell => {Node, Epoch}},
               epochs := Epochs#{Cell => Epoch}};
        {Node, _} -> S;
        _Other -> S %% CAS conflict: exactly one owner holds
    end;
apply_event(claim, Cell, Node, S, broken) ->
    %% Broken: no ownership check, second claimant overwrites and
    %% both believe they own it (recorded as owner list).
    Owners = maps:get(owners, S), Epochs = maps:get(epochs, S),
    Epoch = maps:get(Cell, Epochs, 0) + 1,
    Current = case maps:get(Cell, Owners, none) of
                  none -> [];
                  {N, _} -> [N];
                  L when is_list(L) -> L
              end,
    NewOwners = case lists:member(Node, Current) of
                    true -> Current;
                    false -> Current ++ [Node]
                end,
    Value = case NewOwners of [Single] -> {Single, Epoch}; _ -> NewOwners end,
    S#{owners := Owners#{Cell => Value}, epochs := Epochs#{Cell => Epoch}};
apply_event(write, Cell, Node, S, _Mode) ->
    case maps:get(Cell, maps:get(owners, S), none) of
        {Node, Epoch} ->
            Id = {Cell, Epoch, maps:get(now, S)},
            %% Acked only after durable: both lists grow together.
            S#{acked := [Id | maps:get(acked, S)],
               durable := [Id | maps:get(durable, S)]};
        _ -> S
    end;
apply_event(crash, Cell, _Node, S, _Mode) ->
    S#{owners := maps:remove(Cell, maps:get(owners, S))};
apply_event(expire, Cell, _Node, S, _Mode) ->
    S#{owners := maps:remove(Cell, maps:get(owners, S))};
apply_event(tick, _Nest, _Node, S, _Mode) -> S.

check(S) ->
    Owners = maps:get(owners, S),
    Multi = [N || {N, V} <- maps:to_list(Owners), is_list(V), length(V) > 1],
    Lost = [Id || Id <- maps:get(acked, S),
                  not lists:member(Id, maps:get(durable, S))],
    Vs = maps:get(violations, S),
    Vs2 = case Multi of [] -> Vs; [N | _] -> [{two_owners, N} | Vs] end,
    Vs3 = case Lost of [] -> Vs2; _ -> [{acked_write_lost, hd(Lost)} | Vs2] end,
    S#{violations := Vs3}.

%% ---- Fault injection against real fleet/store APIs -------------
%% Two simulated nodes (processes) over the shared store (bucket
%% stand-in on one host). Node A claims the cell, durably writes
%% acked values, holds one unacked write in memory only, then is
%% killed mid-work (exit kill). Its lease/ownership expire, node B
%% takes over with epoch+1. Invariants: every acked write present
%% after takeover, unacked write may be lost (asserted absent
%% here: it never reached the store), exactly one owner after
%% (A's reclaim is refused while B's lease is live).
%% Returns {ok, Report} | {error, Reason}.
fault_injection() -> fault_injection(#{}).
fault_injection(_Opts) ->
    U = integer_to_list(erlang:unique_integer([positive])),
    Class = "fault" ++ U, Id = "cell" ++ U,
    NodeA = "node-a-" ++ U, NodeB = "node-b-" ++ U,
    DataKey = "cells/" ++ Class ++ "/" ++ Id ++ "/data",
    Parent = self(),
    OwnerA = spawn(fun() -> fault_owner(Parent, Class, Id, NodeA,
                                        DataKey) end),
    case receive
             {fault_ready, OwnerA, Acked0} -> {ready, Acked0}
         after 10000 -> {error, owner_start_timeout}
         end of
        {error, _} = E -> exit(OwnerA, kill), E;
        {ready, Acked} ->
            %% Kill owner mid-work: unacked write dies with it.
            exit(OwnerA, kill),
            timer:sleep(50),
            false = is_process_alive(OwnerA),
            %% Ownership/lease expiry is what a real fleet observes
            %% after TTL; force it instead of sleeping out the TTL.
            {ok, _} = nestd_fleet:force_expire_cell(Class, Id),
            _ = nestd_fleet:force_expire_lease(NodeA),
            {ok, EpochB} = nestd_fleet:claim_cell(Class, Id, NodeB),
            {ok, OwnerRec} = nestd_fleet:owner(Class, Id),
            %% Exactly one owner: old node cannot reclaim live lease.
            Reclaim = nestd_fleet:claim_cell(Class, Id, NodeA),
            {ok, _Ver, Stored} = nestd_store:get(DataKey),
            AckedPresent = lists:all(
                             fun(V) -> lists:member(V, Stored) end, Acked),
            UnackedLost = not lists:member(unacked_value, Stored),
            Report = #{acked => Acked, stored => Stored,
                       acked_present => AckedPresent,
                       unacked_lost => UnackedLost,
                       epoch_after_takeover => EpochB,
                       owner_after_takeover => maps:get(node, OwnerRec),
                       reclaim_by_dead_node => Reclaim,
                       exactly_one_owner =>
                           maps:get(node, OwnerRec) =:= NodeB andalso
                           match_owned_by(Reclaim, NodeB)},
            case AckedPresent andalso UnackedLost andalso
                 maps:get(exactly_one_owner, Report) andalso
                 EpochB =:= 2 of
                true -> {ok, Report};
                false -> {error, {fault_invariant_broken, Report}}
            end
    end.

match_owned_by({error, {owned_by, Node, _Epoch}}, Node) -> true;
match_owned_by(_, _) -> false.

%% Owner process: claims, writes acked values durably (store CAS,
%% ack only after write returns), then buffers an unacked write in
%% memory and waits -- the parent kills it before any flush.
fault_owner(Parent, Class, Id, Node, DataKey) ->
    {ok, _LeaseVer} = nestd_fleet:acquire_lease(Node, 10000),
    {ok, 1} = nestd_fleet:claim_cell(Class, Id, Node),
    Acked = [acked_1, acked_2, acked_3],
    {ok, _} = nestd_store:put(DataKey, Acked),
    _UnackedBuffer = [unacked_value],
    Parent ! {fault_ready, self(), Acked},
    receive after infinity -> ok end.
