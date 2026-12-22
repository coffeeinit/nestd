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
    HasEpoch = maps:is_key(epoch, Opts),
    if not is_function(Proof, 0) ->
           {error, {invalid_gate_options, proof}};
       not is_function(Ownership, 0) ->
           {error, {invalid_gate_options, ownership}};
       not HasEpoch ->
           {error, {invalid_gate_options, epoch}};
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

%% Proof first, ownership re-read second; both must pass.
proven_result(Opts) ->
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

init([]) -> {ok, #{}}.

handle_call({submit, Waiter, Reply, CheckFun}, _From, Pending) ->
    Ref = make_ref(),
    Gate = self(),
    Worker = spawn(fun() ->
                       Result = (catch CheckFun()),
                       Gate ! {durability_done, Ref, Result}
                   end),
    erlang:monitor(process, Worker),
    {reply, {ok, Ref}, Pending#{Ref => {Waiter, Reply, Worker}}};
handle_call(pending, _From, Pending) ->
    {reply, maps:size(Pending), Pending}.

handle_cast(_, Pending) -> {noreply, Pending}.

handle_info({durability_done, Ref, Result}, Pending) ->
    case maps:take(Ref, Pending) of
        error -> {noreply, Pending};
        {{Waiter, Reply, _Worker}, Pending2} ->
            case Result of
                ok -> Waiter ! {gate_released, Ref, Reply};
                {error, Reason} -> Waiter ! {gate_failed, Ref, Reason};
                {'EXIT', Reason} ->
                    Waiter ! {gate_failed, Ref, {durability_crashed, Reason}};
                Other ->
                    Waiter ! {gate_failed, Ref, {bad_durability_result, Other}}
            end,
            {noreply, Pending2}
    end;
handle_info({'DOWN', _M, process, Worker, Reason}, Pending) ->
    %% Worker died without reporting (killed): fail, never release.
    Failed = [{Ref, Waiter} || {Ref, {Waiter, _R, W}} <- maps:to_list(Pending),
                               W =:= Worker],
    [Waiter ! {gate_failed, Ref, {durability_crashed, Reason}}
     || {Ref, Waiter} <- Failed],
    {noreply, maps:without([Ref || {Ref, _} <- Failed], Pending)};
handle_info(_, Pending) -> {noreply, Pending}.
