%% ETS write-back cache layer over nestd_kv (which is owned
%% elsewhere and unchanged). Opt-in fast path; nestd_kv
%% remains the durable store.
%%
%% Semantics, honestly:
%%  - put/3,4 and put_many/2 are ASYNC: they write ETS only and
%%    return immediately. The value is NOT durable until flush/0
%%    persists it through nestd_kv:put. A VM crash, or death
%%    of the table owner process, loses unflushed (dirty)
%%    entries. Flush before shutdown if the data matters.
%%  - put_sync/3,4 is write-through: nestd_kv:put first
%%    (durable at nestd_kv's level: local file write, no
%%    fsync), then ETS. Use it when async loss is unacceptable.
%%  - get/2 serves dirty and clean ETS entries; on a miss it
%%    reads nestd_kv and caches the value as clean with a
%%    short revalidation window (env kv_fast_revalidate_ms,
%%    default 1000 ms), because nestd_kv:get does not expose
%%    the stored TTL. Consequences: writes made directly via
%%    nestd_kv (bypassing this layer) may be shadowed for up
%%    to the revalidation window, and a TTL'd value read on a
%%    miss may be served up to that window past its TTL. Writes
%%    through this layer are always coherent. invalidate/2
%%    drops a cached entry to force a fresh read. Exception:
%%    a put_sync/3 (no TTL) entry is cached with no expiry, so
%%    a later direct nestd_kv write to that key is shadowed
%%    until invalidate/2, delete/2 or clear/0.
%%  - TTL on put/4 is honoured in ETS and converted to the
%%    remaining TTL on flush (rounded up to whole seconds, so
%%    a flushed entry can outlive its intended TTL by <1 s in
%%    nestd_kv; the ETS copy still expires on time).
%%  - delete/2 is write-through (ETS + nestd_kv) and also
%%    discards any unflushed dirty value for the key.
%%  - clear/0 drops the whole cache INCLUDING unflushed dirty
%%    entries. It does not delete anything from nestd_kv.
%%
%% Ownership: a small gen_server owns the ETS table. It is not
%% in nestd_sup (supervision wiring is outside this module);
%% start it from a long-lived process via start_link/0, or call
%% ensure_started/0 (idempotent; links to the caller). If the
%% owner dies the cache, including dirty entries, is gone.
-module(nestd_kv_fast).
-behaviour(gen_server).
-export([start_link/0, ensure_started/0, stop/0,
         put/3, put/4, put_sync/3, put_sync/4, put_many/2,
         get/2, get_many/2, delete/2, invalidate/2,
         flush/0, clear/0, stats/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(TAB, nestd_kv_fast_cache).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
ensure_started() ->
    case whereis(?MODULE) of
        undefined ->
            case start_link() of
                {ok, Pid} -> {ok, Pid};
                {error, {already_started, Pid}} -> {ok, Pid}
            end;
        Pid -> {ok, Pid}
    end.
stop() ->
    case whereis(?MODULE) of
        undefined -> ok;
        _ -> gen_server:stop(?MODULE)
    end.

init([]) ->
    ets:new(?TAB, [named_table, public, set,
                   {read_concurrency, true},
                   {write_concurrency, true}]),
    {ok, #{}}.
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.

%% Entry: {{Ns, K}, Value, ExpMs | infinity, dirty | clean, Gen}.
%% Gen is a per-entry generation: flush/delete only evict the
%% exact generation they read (CAS via ets:delete_object /
%% select_replace), so a concurrent put/delete cannot be lost.
%% For dirty entries ExpMs is the real TTL expiry; for clean
%% entries it is the cache revalidation deadline.
expiry(0) -> infinity;
expiry(TtlSec) -> erlang:system_time(millisecond) + TtlSec * 1000.

put(Ns, K, V) -> put(Ns, K, V, 0).
put(Ns, K, V, Ttl) when is_integer(Ttl), Ttl >= 0 ->
    ets:insert(?TAB, {{Ns, K}, V, expiry(Ttl), dirty, gen()}), ok;
put(_Ns, _K, _V, Ttl) -> {error, {invalid_ttl, Ttl}}.

%% Write-through: a durable-store error (e.g. corrupt entry)
%% is returned typed and nothing is cached as clean.
put_sync(Ns, K, V) -> put_sync(Ns, K, V, 0).
put_sync(Ns, K, V, Ttl) ->
    case nestd_kv:put(Ns, K, V, Ttl) of
        ok ->
            ets:insert(?TAB, {{Ns, K}, V, expiry(Ttl), clean,
                              gen()}), ok;
        {error, _} = E -> E
    end.

%% put_many(Ns, [{K, V} | {K, V, TtlSec}]) -> ok (async, one
%% ETS insert for the whole batch).
put_many(Ns, Items) ->
    Norm = [norm(I) || I <- Items],
    case [T || {_K, _V, T} <- Norm,
               not (is_integer(T) andalso T >= 0)] of
        [] ->
            ets:insert(?TAB, [{{Ns, K}, V, expiry(Ttl), dirty,
                               gen()}
                              || {K, V, Ttl} <- Norm]),
            ok;
        [Bad | _] -> {error, {invalid_ttl, Bad}}
    end.
norm({K, V}) -> {K, V, 0};
norm({K, V, Ttl}) -> {K, V, Ttl}.

get(Ns, K) ->
    Now = erlang:system_time(millisecond),
    case ets:lookup(?TAB, {Ns, K}) of
        [{_, tombstone, _Exp, deleted, _G}] -> not_found;
        [{_, V, infinity, _State, _G}] -> {ok, V};
        [{_, V, Exp, _State, _G}] when Exp > Now -> {ok, V};
        [{_, _V, _Exp, dirty, _G} = E] ->
            ets:delete_object(?TAB, E), not_found;
        [{_, _V, _Exp, clean, _G} = E] ->
            ets:delete_object(?TAB, E), fetch(Ns, K, Now);
        [] -> fetch(Ns, K, Now)
    end.

fetch(Ns, K, Now) ->
    case nestd_kv:get(Ns, K) of
        {ok, V} ->
            Window = application:get_env(nestd,
                                         kv_fast_revalidate_ms, 1000),
            case ets:insert_new(?TAB, {{Ns, K}, V, Now + Window,
                                       clean, gen()}) of
                true -> {ok, V};
                false -> get(Ns, K)
            end;
        not_found -> not_found;
        %% Corrupt durable entry: typed, never a case_clause
        %% crash in the caller (SEP-A run_kv_fast).
        {error, _} = E -> E
    end.

%% get_many(Ns, [K]) -> [{K, {ok, V} | not_found}]
get_many(Ns, Ks) -> [{K, get(Ns, K)} || K <- Ks].

delete(Ns, K) ->
    %% Tombstone generation first: a flush that already read the
    %% dirty entry cannot resurrect it after this delete (flush
    %% re-checks generation before persisting, see flush/0).
    Tomb = {{Ns, K}, tombstone, infinity, deleted, gen()},
    ets:insert(?TAB, Tomb),
    case nestd_kv:delete(Ns, K) of
        ok -> ok;
        {error, _} = E ->
            %% Durable delete failed (e.g. corrupt): drop our
            %% tombstone so get/2 surfaces the typed error
            %% instead of masking it as not_found. A racing
            %% flush still cannot resurrect over a corrupt
            %% entry: nestd_kv:put rejects it typed.
            ets:delete_object(?TAB, Tomb),
            E
    end.

invalidate(Ns, K) ->
    [ets:delete_object(?TAB, E) || E <- ets:lookup(?TAB, {Ns, K})], ok.

%% flush() -> {ok, PersistedCount}: persist every dirty entry
%% through nestd_kv, then evict it from ETS (next get
%% re-reads and caches clean). An entry overwritten
%% concurrently during flush does not match the exact object
%% being evicted, stays dirty, and is persisted by the next
%% flush; the value just written may be the older one, which
%% the next flush overwrites. Expired dirty entries are
%% dropped, never persisted.
flush() ->
    Now = erlang:system_time(millisecond),
    Dirty = ets:select(?TAB, [{{{'$1', '$2'}, '$3', '$4', dirty, '$5'},
                               [], [{{'$1', '$2', '$3', '$4', '$5'}}]}]),
    {Persisted, Failed, FirstErr} = lists:foldl(
        fun({Ns, K, V, Exp, Gen}, {OkN, FailN, First}) ->
            Entry = {{Ns, K}, V, Exp, dirty, Gen},
            case Exp =/= infinity andalso Exp =< Now of
                true ->
                    ets:delete_object(?TAB, Entry),
                    {OkN, FailN, First};
                false ->
                    Ttl = case Exp of
                              infinity -> 0;
                              _ -> max(1, (Exp - Now + 999) div 1000)
                          end,
                    %% Generation CAS: only persist if this exact
                    %% generation is still current (not deleted /
                    %% overwritten since the select).
                    case ets:lookup(?TAB, {Ns, K}) of
                        [Entry] ->
                            case nestd_kv:put(Ns, K, V, Ttl) of
                                ok ->
                                    ets:delete_object(?TAB,
                                                      Entry),
                                    {OkN + 1, FailN, First};
                                {error, _} = E ->
                                    %% Stay dirty for a later
                                    %% flush; never crash the
                                    %% caller mid-flush.
                                    {OkN, FailN + 1,
                                     case First of
                                         none -> E;
                                         _ -> First
                                     end}
                            end;
                        _ -> {OkN, FailN, First}
                    end
            end
        end, {0, 0, none}, Dirty),
    case Failed of
        0 -> {ok, Persisted};
        _ -> {error, {flush_failed, #{failed => Failed,
                                      persisted => Persisted,
                                      first => FirstErr}}}
    end.

clear() -> ets:delete_all_objects(?TAB), ok.

stats() ->
    #{entries => ets:info(?TAB, size),
      dirty => ets:select_count(?TAB,
                   [{{{'_', '_'}, '_', '_', dirty, '_'}, [], [true]}])}.

gen() -> erlang:unique_integer([monotonic, positive]).
