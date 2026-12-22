%% Output gate: a deferred reply is released only after durability
%% is proven (RPO=0 output gate, enforced).
%%
%% submit/3,4: durability fun only. The caller later receives
%% {gate_released, Ref, Reply} on ok, or {gate_failed, Ref, Reason}
%% (reply never released) otherwise. release_after/2 is synchronous.
%%
%% submit_proven/3,4 and release_after_proven/2 add the ownership
%% half of the gate: the reply is held until BOTH
%%   1. the durability proof callback succeeds
%%      (fun(() -> ok | {ok, Proof} | {error, Reason})), and then
%%   2. an ownership re-read still matches the expected epoch
%%      (fun(() -> {ok, Epoch} | Epoch | {error, Reason})).
%% The re-read runs after the proof, so an epoch change during the
%% proof is caught. Proof failure, ownership failure, or a stale
%% epoch all produce an error ({gate_failed, Ref, Reason} /
%% {error, Reason}); a success reply is never released in those
%% cases. Reasons: {proof_failed, R} | {proof_crashed, R} |
%% {bad_proof_result, Other} | {stale_epoch, Expected, Actual} |
%% {ownership_failed, R} | {ownership_crashed, R}.
-module(nestd_gate).
-behaviour(gen_server).
-export([start_link/0, start_link/1, stop/1, submit/3, submit/4,
         submit_proven/3, submit_proven/4, pending/1,
         submit_group/5, group_stats/1,
         release_after/2, release_after_proven/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> start_link(undefined).
start_link(Name) ->
    case Name of
        undefined -> gen_server:start_link(?MODULE, [], []);
        _ -> gen_server:start_link({local, Name}, ?MODULE, [], [])
    end.
stop(Gate) -> gen_server:stop(Gate).

%% DurabilityFun: fun(() -> ok | {error, term()})
submit(Gate, Reply, DurabilityFun) -> submit(Gate, self(), Reply, DurabilityFun).
submit(Gate, Waiter, Reply, DurabilityFun) ->
    gen_server:call(Gate, {submit, Waiter, Reply,
                           fun() -> legacy_result(DurabilityFun) end}).

%% Opts: #{proof => fun(() -> ok | {ok,_} | {error,_}),
%%         epoch => term(),                       % expected epoch
%%         ownership => fun(() -> {ok, Epoch} | Epoch | {error,_})}
submit_proven(Gate, Reply, Opts) -> submit_proven(Gate, self(), Reply, Opts).
submit_proven(Gate, Waiter, Reply, Opts) ->
    case validate_proven(Opts) of
        ok -> gen_server:call(Gate, {submit, Waiter, Reply,
                                     fun() -> proven_result(Opts) end});
        {error, _} = E -> E
    end.

pending(Gate) -> gen_server:call(Gate, pending).
%% v1.2.0 group commit: replies sharing GroupKey (cell+epoch)
%% coalesce WindowMs/64 max; ONE proof+ownership check (first
%% Opts; group only replies that proof covers) releases batch.
submit_group(Gate, GroupKey, Reply, Opts, WindowMs) ->
    case validate_proven(Opts) of
        ok -> gen_server:call(Gate, {submit_group, self(), GroupKey, Reply, Opts, WindowMs});
        {error, _} = E -> E
    end.
group_stats(Gate) -> gen_server:call(Gate, group_stats).

release_after(DurabilityFun, Reply) ->
    case legacy_result(DurabilityFun) of
        ok -> {ok, Reply};
        {error, Reason} -> {error, Reason}
    end.

release_after_proven(Reply, Opts) ->
    case validate_proven(Opts) of
        ok ->
            case proven_result(Opts) of
                ok -> {ok, Reply};
                {error, Reason} -> {error, Reason}
            end;
        {error, _} = E -> E
    end.

validate_proven(Opts) when is_map(Opts) ->
    Proof = maps:get(proof, Opts, none),
    Ownership = maps:get(ownership, Opts, none),
    Epoch = maps:get(epoch, Opts, none),
    Timeout = maps:get(timeout_ms, Opts, 10000),
    if not is_function(Proof, 0) ->
           {error, {invalid_gate_options, proof}};
       not is_function(Ownership, 0) ->
           {error, {invalid_gate_options, ownership}};
       Epoch =:= none orelse Epoch =:= undefined ->
           %% Epoch must be present and is compared exactly on
           %% group join / ownership re-read (any term: fleet
           %% epochs are integers, legacy callers use atoms).
           {error, {invalid_gate_options, epoch}};
       not (is_integer(Timeout) andalso Timeout > 0) ->
           {error, {invalid_gate_options, timeout_ms}};
       true -> ok
    end;
validate_proven(_) -> {error, {invalid_gate_options, not_a_map}}.

%% Normalise a legacy durability fun to ok | {error, Reason},
%% preserving the historical reason shapes.
legacy_result(Fun) ->
    case (catch Fun()) of
        ok -> ok;
        {error, Reason} -> {error, Reason};
        {'EXIT', Reason} -> {error, {durability_crashed, Reason}};
        Other -> {error, {bad_durability_result, Other}}
    end.

%% Proof first, ownership re-read second; both must pass, within
%% timeout_ms (default 10s): a hung proof fails, never releases.
proven_result(Opts) ->
    Timeout = maps:get(timeout_ms, Opts, 10000),
    Parent = self(),
    Pid = spawn(fun() -> Parent ! {self(), proven_result_inner(Opts)} end),
    receive
        {Pid, Result} -> Result
    after Timeout ->
        exit(Pid, kill),
        {error, {proof_timeout, Timeout}}
    end.
proven_result_inner(Opts) ->
    Proof = maps:get(proof, Opts),
    case (catch Proof()) of
        ok -> check_ownership(Opts);
        {ok, _ProofTerm} -> check_ownership(Opts);
        {error, Reason} -> {error, {proof_failed, Reason}};
        {'EXIT', Reason} -> {error, {proof_crashed, Reason}};
        Other -> {error, {bad_proof_result, Other}}
    end.

check_ownership(Opts) ->
    Expected = maps:get(epoch, Opts),
    Ownership = maps:get(ownership, Opts),
    case (catch Ownership()) of
        {ok, Expected} -> ok;
        {ok, Actual} -> {error, {stale_epoch, Expected, Actual}};
        {error, Reason} -> {error, {ownership_failed, Reason}};
        {'EXIT', Reason} -> {error, {ownership_crashed, Reason}};
        Expected -> ok;
        Actual -> {error, {stale_epoch, Expected, Actual}}
    end.

init([]) -> {ok, #{pending => #{}, groups => #{}, group_workers => #{},
                   stats => #{batches => 0, replies => 0, proofs => 0}}}.

handle_call({submit, Waiter, Reply, CheckFun}, _From, S) ->
    Ref = make_ref(), Gate = self(),
    Worker = spawn(fun() -> Gate ! {durability_done, Ref, (catch CheckFun())} end),
    erlang:monitor(process, Worker),
    Pending = maps:get(pending, S),
    {reply, {ok, Ref}, S#{pending := Pending#{Ref => {Waiter, Reply, Worker}}}};
handle_call({submit_group, Waiter, Key, Reply, Opts, WindowMs}, _From, S) ->
    Ref = make_ref(), Groups = maps:get(groups, S),
    case maps:get(Key, Groups, none) of
        none ->
            erlang:send_after(max(0, WindowMs), self(), {flush_group, Key}),
            G = #{opts => Opts, waiters => [{Ref, Waiter, Reply}]},
            {reply, {ok, Ref}, S#{groups := Groups#{Key => G}}};
        G ->
            case maps:get(epoch, maps:get(opts, G)) =:=
                 maps:get(epoch, Opts) of
                false ->
                    {reply, {error, {epoch_mismatch,
                                     maps:get(epoch, maps:get(opts, G)),
                                     maps:get(epoch, Opts)}}, S};
                true -> join_group(Key, Ref, Waiter, Reply, G, Groups, S)
            end
    end;
handle_call(pending, _From, S) ->
    {reply, maps:size(maps:get(pending, S)) +
            lists:sum([length(maps:get(waiters, G)) || G <- maps:values(maps:get(groups, S))]), S};
handle_call(group_stats, _From, S) -> {reply, maps:get(stats, S), S}.
join_group(Key, Ref, Waiter, Reply, G, Groups, S) ->
    Waiters = [{Ref, Waiter, Reply} | maps:get(waiters, G)],
    S2 = S#{groups := Groups#{Key := G#{waiters := Waiters}}},
    case length(Waiters) >= 64 of
        true -> self() ! {flush_group, Key}; false -> ok end,
    {reply, {ok, Ref}, S2}.
handle_cast(_, S) -> {noreply, S}.
handle_info({flush_group, Key}, S) ->
    case maps:take(Key, maps:get(groups, S)) of
        error -> {noreply, S};
        {G, Groups2} ->
            Gate = self(), Opts = maps:get(opts, G), Waiters = maps:get(waiters, G),
            Worker = spawn(fun() -> Gate ! {group_done, self(), Waiters, (catch proven_result(Opts))} end),
            erlang:monitor(process, Worker),
            St = maps:get(stats, S),
            St2 = St#{batches := maps:get(batches, St) + 1,
                      proofs := maps:get(proofs, St) + 1,
                      replies := maps:get(replies, St) + length(Waiters)},
            GW = maps:get(group_workers, S, #{}),
            {noreply, S#{groups := Groups2, stats := St2,
                         group_workers := GW#{Worker => Waiters}}}
    end;
handle_info({group_done, Worker, Waiters, Result}, S) ->
    [case Result of
         ok -> W ! {gate_released, Ref, Reply};
         {error, R} -> W ! {gate_failed, Ref, R};
         {'EXIT', R} -> W ! {gate_failed, Ref, {durability_crashed, R}};
         Other -> W ! {gate_failed, Ref, {bad_durability_result, Other}}
     end || {Ref, W, Reply} <- Waiters],
    GW = maps:get(group_workers, S, #{}),
    {noreply, S#{group_workers := maps:remove(Worker, GW)}};
handle_info({durability_done, Ref, Result}, S) ->
    case maps:take(Ref, maps:get(pending, S)) of
        error -> {noreply, S};
        {{Waiter, Reply, _W}, Pending2} ->
            case Result of
                ok -> Waiter ! {gate_released, Ref, Reply};
                {error, R} -> Waiter ! {gate_failed, Ref, R};
                {'EXIT', R} -> Waiter ! {gate_failed, Ref, {durability_crashed, R}};
                Other -> Waiter ! {gate_failed, Ref, {bad_durability_result, Other}}
            end,
            {noreply, S#{pending := Pending2}}
    end;
handle_info({'DOWN', _M, process, Worker, Reason}, S) ->
    Pending = maps:get(pending, S),
    Failed = [{Ref, W} || {Ref, {W, _R, Wk}} <- maps:to_list(Pending), Wk =:= Worker],
    [W ! {gate_failed, Ref, {durability_crashed, Reason}} || {Ref, W} <- Failed],
    GW = maps:get(group_workers, S, #{}),
    GroupWaiters = maps:get(Worker, GW, []),
    [W ! {gate_failed, Ref, {durability_crashed, Reason}}
     || {Ref, W, _Reply} <- GroupWaiters],
    {noreply, S#{pending := maps:without([R || {R, _} <- Failed], Pending),
                 group_workers := maps:remove(Worker, GW)}};
handle_info(_, S) -> {noreply, S}.
