%% KV namespaces over the store, with TTL (seconds, 0 = forever)
%% and cursor pagination over sorted keys.
%% Entries carry a version timestamp {Microsecond, Seq, Origin}
%% for last-writer-wins replication (nestd_kv_repl). Stored
%% forms: {Value, Expires, Ts} | {tombstone, Ts}; legacy
%% {Value, Expires} entries still read (Ts = epoch). Local
%% put/delete notify the replicator when it is running; replica
%% writes go through apply_entry/4 directly on the store so they
%% never re-trigger replication.
-module(nestd_kv).
-export([put/3, put/4, get/2, delete/2, list/1, list_page/2,
         list_page/3, get_versioned/2, entry/2, apply_entry/4,
         version_now/0]).

key(Ns, K) -> "kv/" ++ Ns ++ "/" ++ K.

version_now() ->
    Origin = case application:get_env(nestd, kv_origin, <<"local">>) of
                 B when is_binary(B) -> B;
                 L when is_list(L) -> list_to_binary(L)
             end,
    {erlang:system_time(microsecond),
     erlang:unique_integer([monotonic, positive]), Origin}.

put(Ns, K, V) -> put(Ns, K, V, 0).
put(Ns, K, V, Ttl) ->
    Exp = case Ttl of 0 -> 0; _ -> erlang:system_time(second) + Ttl end,
    Ts = version_now(),
    %% CAS LWW: a concurrent newer write/tombstone is never
    %% clobbered by an older local put.
    case apply_cas(key(Ns, K), {V, Exp, Ts}, Ts) of
        applied -> nestd_kv_repl:notify({put, Ns, K, V, Exp, Ts}), ok;
        {stale, _} -> ok
    end.

get(Ns, K) ->
    case entry(Ns, K) of
        {ok, {value, V, 0}, _Ts} -> {ok, V};
        {ok, {value, V, Exp}, _Ts} ->
            case erlang:system_time(second) < Exp of
                true -> {ok, V};
                false -> delete(Ns, K), not_found
            end;
        _ -> not_found
    end.

get_versioned(Ns, K) ->
    case entry(Ns, K) of
        {ok, {value, V, _Exp}, Ts} -> {ok, V, Ts};
        _ -> not_found
    end.

%% entry(Ns, K) -> {ok, {value, V, Exp} | tombstone, Ts} | not_found
entry(Ns, K) ->
    case nestd_store:get(key(Ns, K)) of
        {ok, _Ver, {tombstone, Ts}} -> {ok, tombstone, Ts};
        {ok, _Ver, {V, Exp, Ts}} -> {ok, {value, V, Exp}, Ts};
        {ok, _Ver, {V, Exp}} -> {ok, {value, V, Exp}, {0, 0, <<>>}};
        not_found -> not_found;
        {error, _} = E -> E
    end.

%% Local delete writes a tombstone (CAS LWW) here too: a delayed
%% older put cannot resurrect the key locally or on replicas.
delete(Ns, K) ->
    Ts = version_now(),
    case apply_cas(key(Ns, K), {tombstone, Ts}, Ts) of
        applied -> nestd_kv_repl:notify({delete, Ns, K, Ts}), ok;
        {stale, _} -> ok
    end.

%% apply_entry(Ns, K, {value, V, Exp} | {value, V} | tombstone, Ts)
%%   -> applied | {stale, ExistingTs}
%% Last-writer-wins: strictly newer Ts wins; equal/older loses
%% (redelivery is therefore idempotent). CAS loop so concurrent
%% applies cannot lose the newer write.
apply_entry(Ns, K, Entry, Ts) ->
    Stored = case Entry of
                 {value, V, Exp} -> {V, Exp, Ts};
                 {value, V} -> {V, 0, Ts};
                 tombstone -> {tombstone, Ts}
             end,
    apply_cas(key(Ns, K), Stored, Ts).

apply_cas(Key, Stored, Ts) ->
    case nestd_store:get(Key) of
        {error, _} = E -> error(E);
        not_found ->
            case nestd_store:put_cas(Key, Stored, none) of
                {ok, _} -> applied;
                {error, conflict} -> apply_cas(Key, Stored, Ts)
            end;
        {ok, Ver, Existing} ->
            ExistingTs = entry_ts(Existing),
            case Ts > ExistingTs of
                false -> {stale, ExistingTs};
                true ->
                    case nestd_store:put_cas(Key, Stored, Ver) of
                        {ok, _} -> applied;
                        {error, conflict} -> apply_cas(Key, Stored, Ts)
                    end
            end
    end.

entry_ts({tombstone, Ts}) -> Ts;
entry_ts({_V, _Exp, Ts}) -> Ts;
entry_ts({_V, _Exp}) -> {0, 0, <<>>}.

list(Ns) -> nestd_store:list("kv/" ++ Ns).

%% list_page(Ns, Cursor, Limit) -> {ok, Keys, NextCursor | none}
%% Keys are bare, sorted; Cursor is none (start) or the last key
%% of the previous page. Expired/tombstoned keys are skipped.
list_page(Ns, Opts) when is_map(Opts) ->
    list_page(Ns, maps:get(cursor, Opts, none), maps:get(limit, Opts, 100)).
list_page(Ns, Cursor, Limit) when is_integer(Limit), Limit > 0 ->
    Prefix = "kv/" ++ Ns ++ "/",
    All = lists:sort([string:prefix(F, Prefix) || F <- list(Ns)]),
    Live = [K || K <- All, get(Ns, K) =/= not_found],
    After = case Cursor of
                none -> Live;
                _ -> [K || K <- Live, K > Cursor]
            end,
    Page = lists:sublist(After, Limit),
    Next = case length(After) > Limit of
               true -> lists:last(Page);
               false -> none
           end,
    {ok, Page, Next}.
