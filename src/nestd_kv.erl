%% KV namespaces over the store, with TTL (seconds, 0 = forever)
%% and cursor pagination over sorted keys.
%% Entries carry a version timestamp {Microsecond, Seq, Origin}
%% for last-writer-wins replication (nestd_kv_repl). Stored
%% forms: {Value, Expires, Ts} | {tombstone, Ts}; legacy
%% {Value, Expires} entries still read (Ts = epoch). Local
%% put/delete notify the replicator when it is running; replica
%% writes go through apply_entry/4 directly on the store so they
%% never re-trigger replication.
%% v1.2.1 chaos hardening: corrupt / wrong-shape entries are
%% typed {error,{corrupt,Key}} from get/put/delete/apply_entry,
%% never silently not_found (which would resurrect the key on
%% the next put) and never a crash. CAS retry is bounded.
-module(nestd_kv).
-export([put/3, put/4, get/2, delete/2, list/1, list_page/2,
         list_page/3, get_versioned/2, entry/2, apply_entry/4,
         version_now/0]).

key(Ns, K) -> "kv/" ++ Ns ++ "/" ++ K.

version_now() ->
    Origin = case application:get_env(nestd, kv_origin, <<"local">>) of
                 B when is_binary(B) -> B;
                 L when is_list(L) -> list_to_binary(L);
                 _ -> <<"local">>
             end,
    {erlang:system_time(microsecond),
     erlang:unique_integer([monotonic, positive]), Origin}.

valid_ts({A, B, Origin}) ->
    is_integer(A) andalso is_integer(B) andalso is_binary(Origin);
valid_ts(_) -> false.

put(Ns, K, V) -> put(Ns, K, V, 0).
put(Ns, K, V, Ttl) when is_integer(Ttl), Ttl >= 0 ->
    Exp = case Ttl of 0 -> 0; _ -> erlang:system_time(second) + Ttl end,
    Ts = version_now(),
    %% CAS LWW: a concurrent newer write/tombstone is never
    %% clobbered by an older local put.
    case apply_cas(key(Ns, K), {V, Exp, Ts}, Ts) of
        applied -> nestd_kv_repl:notify({put, Ns, K, V, Exp, Ts}), ok;
        {stale, _} -> ok;
        {error, _} = E -> E
    end;
put(_Ns, _K, _V, Ttl) -> {error, {invalid_ttl, Ttl}}.

%% get -> {ok, V} | not_found | {error, _} (corrupt is an error,
%% not an absence).
get(Ns, K) ->
    case entry(Ns, K) of
        {ok, {value, V, 0}, _Ts} -> {ok, V};
        {ok, {value, V, Exp}, _Ts} ->
            case erlang:system_time(second) < Exp of
                true -> {ok, V};
                false -> _ = delete(Ns, K), not_found
            end;
        {ok, tombstone, _Ts} -> not_found;
        not_found -> not_found;
        {error, _} = E -> E
    end.

get_versioned(Ns, K) ->
    case entry(Ns, K) of
        {ok, {value, V, _Exp}, Ts} -> {ok, V, Ts};
        {ok, tombstone, _Ts} -> not_found;
        not_found -> not_found;
        {error, _} = E -> E
    end.

%% entry(Ns, K) -> {ok, {value, V, Exp} | tombstone, Ts}
%%               | not_found | {error, _}
%% A stored term that is not a well-formed entry is corrupt.
entry(Ns, K) ->
    Key = key(Ns, K),
    case nestd_store:get(Key) of
        {ok, _Ver, {tombstone, Ts}} ->
            case valid_ts(Ts) of
                true -> {ok, tombstone, Ts};
                false -> {error, {corrupt, Key}}
            end;
        {ok, _Ver, {V, Exp, Ts}} when is_integer(Exp), Exp >= 0 ->
            case valid_ts(Ts) of
                true -> {ok, {value, V, Exp}, Ts};
                false -> {error, {corrupt, Key}}
            end;
        {ok, _Ver, {V, Exp}} when is_integer(Exp), Exp >= 0 ->
            {ok, {value, V, Exp}, {0, 0, <<>>}};
        {ok, _Ver, _Other} -> {error, {corrupt, Key}};
        not_found -> not_found;
        {error, _} = E -> E
    end.

%% Local delete writes a tombstone (CAS LWW) here too: a delayed
%% older put cannot resurrect the key locally or on replicas.
delete(Ns, K) ->
    Ts = version_now(),
    case apply_cas(key(Ns, K), {tombstone, Ts}, Ts) of
        applied -> nestd_kv_repl:notify({delete, Ns, K, Ts}), ok;
        {stale, _} -> ok;
        {error, _} = E -> E
    end.

%% apply_entry(Ns, K, {value, V, Exp} | {value, V} | tombstone, Ts)
%%   -> applied | {stale, ExistingTs} | {error, _}
%% Last-writer-wins: strictly newer Ts wins; equal/older loses
%% (redelivery is therefore idempotent). CAS loop so concurrent
%% applies cannot lose the newer write.
apply_entry(Ns, K, Entry, Ts) ->
    case valid_ts(Ts) of
        false -> {error, {invalid_version, Ts}};
        true ->
            case Entry of
                {value, V, Exp} when is_integer(Exp), Exp >= 0 ->
                    apply_cas(key(Ns, K), {V, Exp, Ts}, Ts);
                {value, V} -> apply_cas(key(Ns, K), {V, 0, Ts}, Ts);
                tombstone -> apply_cas(key(Ns, K), {tombstone, Ts}, Ts);
                _ -> {error, {invalid_entry, Entry}}
            end
    end.

apply_cas(Key, Stored, Ts) -> apply_cas(Key, Stored, Ts, 1000).

apply_cas(Key, _Stored, _Ts, 0) -> {error, {kv_cas_contention, Key}};
apply_cas(Key, Stored, Ts, Retries) ->
    case nestd_store:get(Key) of
        {error, _} = E -> E;
        not_found ->
            case nestd_store:put_cas(Key, Stored, none) of
                {ok, _} -> applied;
                {error, conflict} ->
                    apply_cas(Key, Stored, Ts, Retries - 1);
                {error, _} = E -> E
            end;
        {ok, Ver, Existing} ->
            case entry_ts(Existing) of
                {error, _} -> {error, {corrupt, Key}};
                ExistingTs ->
                    case Ts > ExistingTs of
                        false -> {stale, ExistingTs};
                        true ->
                            case nestd_store:put_cas(Key, Stored, Ver) of
                                {ok, _} -> applied;
                                {error, conflict} ->
                                    apply_cas(Key, Stored, Ts,
                                              Retries - 1);
                                {error, _} = E -> E
                            end
                    end
            end
    end.

entry_ts({tombstone, Ts}) ->
    case valid_ts(Ts) of true -> Ts; false -> {error, corrupt_entry} end;
entry_ts({_V, Exp, Ts}) when is_integer(Exp), Exp >= 0 ->
    case valid_ts(Ts) of true -> Ts; false -> {error, corrupt_entry} end;
entry_ts({_V, Exp}) when is_integer(Exp), Exp >= 0 -> {0, 0, <<>>};
entry_ts(_) -> {error, corrupt_entry}.

list(Ns) -> nestd_store:list("kv/" ++ Ns).

%% list_page(Ns, Cursor, Limit) -> {ok, Keys, NextCursor | none}
%% Keys are bare, sorted; Cursor is none (start) or the last key
%% of the previous page. Expired/tombstoned/corrupt keys are
%% skipped (corrupt keys still error via get/2 directly).
list_page(Ns, Opts) when is_map(Opts) ->
    list_page(Ns, maps:get(cursor, Opts, none),
              maps:get(limit, Opts, 100));
list_page(_Ns, Opts) -> {error, {invalid_options, Opts}}.
list_page(Ns, Cursor, Limit) when is_integer(Limit), Limit > 0 ->
    Prefix = "kv/" ++ Ns ++ "/",
    All = lists:sort([K || F <- list(Ns),
                           K <- [string:prefix(F, Prefix)],
                           K =/= nomatch]),
    Live = [K || K <- All, case get(Ns, K) of
                                {ok, _} -> true;
                                _ -> false
                            end],
    After = case Cursor of
                none -> Live;
                _ -> [K || K <- Live, K > Cursor]
            end,
    Page = lists:sublist(After, Limit),
    Next = case length(After) > Limit of
               true -> lists:last(Page);
               false -> none
           end,
    {ok, Page, Next};
list_page(_Ns, _Cursor, Limit) -> {error, {invalid_limit, Limit}}.
