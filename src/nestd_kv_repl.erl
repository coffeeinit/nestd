%% Eventual KV replication: local puts/deletes in a source
%% namespace are queued and applied asynchronously to the replica
%% namespace with their version timestamps. Resolution is
%% last-writer-wins (nestd_kv:apply_entry/4); deletes travel as
%% tombstones so delayed older puts cannot resurrect a key.
%% sync/0 flushes the queue and reconciles by scanning source
%% namespaces, giving tests (and shutdown) a deterministic point
%% where the replica has converged.
-module(nestd_kv_repl).
-behaviour(gen_server).
-export([start_link/1, stop/0, sync/0, status/0, notify/1,
         apply_remote/4]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

%% start_link(#{replicas => [{SourceNs, ReplicaNs}] | #{Src => Dst},
%%              flush_ms => Ms (default 25)})
start_link(Opts) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, Opts, []).

stop() ->
    case whereis(?MODULE) of
        undefined -> {error, not_started};
        _ -> gen_server:stop(?MODULE)
    end.

%% Called by nestd_kv on local writes; no-op when not running.
notify(Event) ->
    case whereis(?MODULE) of
        undefined -> ok;
        _Pid -> gen_server:cast(?MODULE, {kv_event, Event}), ok
    end.

%% sync() -> {ok, Stats} | {error, not_started}
%% Flush queued events and reconcile source scans; on return the
%% replica reflects every source write made before the call.
sync() ->
    case whereis(?MODULE) of
        undefined -> {error, not_started};
        _ -> gen_server:call(?MODULE, sync, 30000)
    end.

status() ->
    case whereis(?MODULE) of
        undefined -> {error, not_started};
        _ -> gen_server:call(?MODULE, status)
    end.

%% apply_remote(SourceNs, Key, {value, V, Exp} | tombstone, Ts)
%%   -> applied | {stale, ExistingTs} | {error, {no_replica, Ns}}
%% Inbound entry from a peer; LWW against the replica copy.
apply_remote(Ns, K, Entry, Ts) ->
    case whereis(?MODULE) of
        undefined -> {error, not_started};
        _ -> gen_server:call(?MODULE, {apply_remote, Ns, K, Entry, Ts})
    end.

init(Opts) ->
    Replicas = case maps:get(replicas, Opts, []) of
                   M when is_map(M) -> M;
                   L when is_list(L) -> maps:from_list(L)
               end,
    {ok, #{replicas => Replicas, queue => [], timer => none,
           flush_ms => maps:get(flush_ms, Opts, 25),
           applied => 0, stale => 0}}.

handle_call(sync, _From, S) ->
    S2 = reconcile(flush(S)),
    {reply, {ok, stats(S2)}, S2};
handle_call(status, _From, S) ->
    {reply, {ok, stats(S)}, S};
handle_call({apply_remote, Ns, K, Entry, Ts}, _From,
            S = #{replicas := Replicas}) ->
    case maps:find(Ns, Replicas) of
        error -> {reply, {error, {no_replica, Ns}}, S};
        {ok, Dst} ->
            Result = nestd_kv:apply_entry(Dst, K, Entry, Ts),
            {reply, Result, count(Result, S)}
    end;
handle_call(_, _From, S) -> {reply, {error, unknown_call}, S}.

handle_cast({kv_event, Event}, S = #{replicas := Replicas}) ->
    Ns = element(2, Event),
    case maps:is_key(Ns, Replicas) of
        false -> {noreply, S};
        true ->
            S2 = S#{queue := [Event | maps:get(queue, S)]},
            {noreply, schedule(S2)}
    end;
handle_cast(_, S) -> {noreply, S}.

handle_info(flush, S) -> {noreply, flush(S#{timer := none})};
handle_info(_, S) -> {noreply, S}.

stats(S) ->
    #{replicas => maps:get(replicas, S),
      queued => length(maps:get(queue, S)),
      applied => maps:get(applied, S),
      stale => maps:get(stale, S)}.

schedule(S = #{timer := none, flush_ms := Ms}) ->
    S#{timer := erlang:send_after(Ms, self(), flush)};
schedule(S) -> S.

count(applied, S) -> S#{applied := maps:get(applied, S) + 1};
count({stale, _}, S) -> S#{stale := maps:get(stale, S) + 1}.

flush(S = #{queue := Queue, replicas := Replicas}) ->
    Events = lists:reverse(Queue),
    S2 = lists:foldl(
           fun(Event, Acc) -> count(apply_event(Event, Replicas), Acc) end,
           S#{queue := []}, Events),
    case maps:get(timer, S2) of
        none -> S2;
        Timer -> erlang:cancel_timer(Timer), S2#{timer := none}
    end.

apply_event({put, Ns, K, V, Exp, Ts}, Replicas) ->
    nestd_kv:apply_entry(maps:get(Ns, Replicas), K, {value, V, Exp}, Ts);
apply_event({delete, Ns, K, Ts}, Replicas) ->
    nestd_kv:apply_entry(maps:get(Ns, Replicas), K, tombstone, Ts).

%% Scan each source namespace and LWW-apply every entry to its
%% replica: converges writes made while the replicator was down.
%% Deletes made while down have no tombstone to scan; they are
%% only propagated live (documented eventual-consistency limit).
reconcile(S = #{replicas := Replicas}) ->
    maps:fold(
      fun(Src, Dst, Acc) ->
          Prefix = "kv/" ++ Src ++ "/",
          Keys = [string:prefix(F, Prefix)
                  || F <- nestd_kv:list(Src),
                     string:prefix(F, Prefix) =/= nomatch],
          lists:foldl(
            fun(K, A) ->
                case nestd_kv:entry(Src, K) of
                    {ok, Entry, Ts} ->
                        count(nestd_kv:apply_entry(Dst, K, Entry, Ts), A);
                    not_found -> A
                end
            end, Acc, Keys)
      end, S, Replicas).
