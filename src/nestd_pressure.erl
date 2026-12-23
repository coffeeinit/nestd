%% Pressure, rebalance, drain. Pure decisions + LRU shed via router.
%% Local resident enforcement is cap-at-activation in the router
%% (cap_excess/2) plus enforce_cap/1 on demand; latch/rebalance
%% are fleet-level decisions for multi-node sampling.
%% Hysteresis latches: soft ceiling 80%, hard cap 95%, release at
%% 80% of each threshold. Rebalance: only densest node donates,
%% 2% deadband, stale/mixed-generation samples move nothing.
-module(nestd_pressure).
-export([new_latch/0, latch/2, shed_count/3, rebalance/1,
         set_drain/1, drain_token/0, readiness/3, enforce_cap/1,
         cap_excess/2]).

new_latch() -> #{soft => false, hard => false}.

%% Ratio = resident/cap or memory fraction 0..1+.
latch(L, Ratio) ->
    Soft = case maps:get(soft, L) of
               false -> Ratio >= 0.80;
               true -> Ratio > 0.80 * 0.80
           end,
    Hard = case maps:get(hard, L) of
               false -> Ratio >= 0.95;
               true -> Ratio > 0.95 * 0.80
           end,
    L2 = L#{soft := Soft, hard := Hard},
    Action = if Hard -> shed_hard; Soft -> shed_soft; true -> none end,
    {L2, Action}.

shed_count(Resident, Cap, Action) ->
    Target = case Action of
                 shed_hard -> trunc(Cap * 0.80);
                 shed_soft -> trunc(Cap * 0.80);
                 none -> Resident
             end,
    max(0, Resident - Target).

%% Samples: [{Node, Resident, Cap, Generation, TimestampMs}]
%% Returns {move, From, Count} | none. Stale (>15s) or mixed
%% generations: none. Only densest donates, beyond 2% deadband.
rebalance(Samples) -> rebalance(Samples, erlang:system_time(millisecond)).
rebalance([], _Now) -> none;
rebalance(Samples, Now) ->
    Gens = lists:usort([G || {_, _, _, G, _} <- Samples]),
    Stale = lists:any(fun({_, _, _, _, Ts}) -> Now - Ts > 15000 end, Samples),
    case {length(Gens), Stale} of
        {1, false} ->
            Ratios = [{R / max(1, C), Node, R} || {Node, R, C, _, _} <- Samples],
            {MaxR, From, FromCount} = lists:max(Ratios),
            {MinR, _To, _} = lists:min(Ratios),
            case MaxR - MinR > 0.02 of
                true -> {move, From, max(1, trunc(FromCount * (MaxR - MinR) / 2))};
                false -> none
            end;
        _ -> none
    end.

%% Drain token advisory in store; readiness fail-closed: draining
%% node not ready unless it is joining capacity (rollout exception,
%% avoids deadlock when all nodes drain during upgrade).
set_drain(Node) ->
    nestd_store:put("fleet/drain", #{node => Node,
                                       at_ms => erlang:system_time(millisecond)}),
    ok.
drain_token() ->
    case nestd_store:get("fleet/drain") of
        {ok, _V, Rec} -> {ok, Rec};
        not_found -> none
    end.

readiness(Node, DrainNode, Joining) ->
    if DrainNode =:= none -> ready;
       DrainNode =/= Node -> ready;
       Joining -> ready;
       true -> not_ready
    end.

%% How many LRU cells to shed before activating one new cell
%% so resident count stays within Cap (0 = room available).
cap_excess(Resident, Cap) -> max(0, Resident - Cap + 1).

%% Enforce residency cap: shed LRU idle cells via router.
enforce_cap(Cap) ->
    Resident = nestd_router:list_resident(),
    Excess = length(Resident) - Cap,
    case Excess > 0 of
        true -> nestd_router:shed_idle(Excess);
        false -> {ok, 0}
    end.
