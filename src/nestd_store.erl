%% Local directory store with conditional put (CAS).
%% Layout mirrors bucket layout: cells/<class>/<id>/own.json etc.
%% Values are Erlang terms in files {Version, Value}; CAS compares Version.
%% Single-host semantics: lock directory via atomic mkdir, write temp + rename.
%% Multi-host authority is the bucket (nestd_s3 conditional PUT); this
%% store is dev / single-node mode.
-module(nestd_store).
-export([dir/0, put/2, put_cas/3, get/1, delete/1, list/1,
         put_binary/2, get_binary/1]).

dir() -> application:get_env(nestd, store_dir, "data").

path(Key) ->
    Parts = [P || P <- string:split(Key, "/", all), P =/= "", P =/= "..", P =/= "."],
    filename:join([dir() | Parts]).

put(Key, Value) -> with_lock(fun() ->
    Ver = case read(Key) of {ok, V, _} -> V + 1; not_found -> 1 end,
    write(Key, Ver, Value), {ok, Ver} end).

%% Expected = none (must not exist) | integer version.
put_cas(Key, Value, Expected) -> with_lock(fun() ->
    case read(Key) of
        not_found when Expected =:= none -> write(Key, 1, Value), {ok, 1};
        {ok, Expected, _} -> write(Key, Expected + 1, Value), {ok, Expected + 1};
        _ -> {error, conflict}
    end end).

get(Key) -> read(Key).

%% Raw binary objects (deploy bundles, assets snapshots).
put_binary(Key, Bin) -> with_lock(fun() ->
    P = path(Key), ok = filelib:ensure_dir(P),
    Tmp = P ++ ".tmp." ++ integer_to_list(erlang:unique_integer([positive])),
    ok = file:write_file(Tmp, Bin), ok = file:rename(Tmp, P), ok end).

get_binary(Key) ->
    case file:read_file(path(Key)) of
        {ok, Bin} -> {ok, Bin};
        {error, enoent} -> not_found;
        {error, Reason} -> {error, Reason}
    end.
delete(Key) -> file:delete(path(Key)), ok.

list(Prefix) ->
    Base = path(Prefix),
    Files = filelib:wildcard(filename:join(Base, "**"), []),
    [string:prefix(F, dir() ++ "/") || F <- Files, filelib:is_regular(F)].

read(Key) ->
    case file:read_file(path(Key)) of
        {ok, Bin} -> {Ver, Val} = binary_to_term(Bin), {ok, Ver, Val};
        {error, enoent} -> not_found;
        {error, _} -> not_found
    end.

write(Key, Ver, Value) ->
    P = path(Key), ok = filelib:ensure_dir(P),
    Tmp = P ++ ".tmp." ++ integer_to_list(erlang:unique_integer([positive])),
    ok = file:write_file(Tmp, term_to_binary({Ver, Value})),
    ok = file:rename(Tmp, P).

with_lock(Fun) ->
    Lock = filename:join(dir(), ".lock"),
    ok = filelib:ensure_dir(filename:join(dir(), "x")),
    acquire(Lock, 15000),
    try Fun() after file:del_dir(Lock) end.

acquire(_Lock, 0) -> error(store_lock_timeout);
acquire(Lock, N) ->
    case file:make_dir(Lock) of
        ok -> ok;
        {error, eexist} -> timer:sleep(2), acquire(Lock, N - 1)
    end.
