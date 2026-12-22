%% Local directory store with conditional put (CAS).
%% Layout mirrors bucket layout: cells/<class>/<id>/own.json etc.
%% Values are Erlang terms in files {Version, Value}; CAS compares Version.
%% v1.1.0 fast paths (benchmark-driven, CAS 500 claimants):
%%  - put_cas(Expected=none): atomic exclusive create, no lock at all;
%%    exactly one of N claimants wins, losers get {error, conflict}
%%    without spinning on a lock directory.
%%  - put/put_binary: tmp file + atomic rename, no global lock.
%%  - put_cas(Expected=integer): per-key lock (hash of key) instead
%%    of one global lock, exponential backoff + jitter on contention
%%    so unrelated keys never block each other.
%% Multi-host authority is the bucket (nestd_s3 conditional PUT); this
%% store is dev / single-node mode.
%% v1.2.1: every put fsyncs tmp file + parent dir (0700 store,
%% 0600 files); put_cas(none) writes tmp then hard-links into
%% place (atomic exclusive, never a torn visible file); corrupt
%% files are {error,{corrupt,Key}}, never not_found.
-module(nestd_store).
-export([dir/0, put/2, put_cas/3, get/1, delete/1, list/1,
         put_binary/2, get_binary/1]).

dir() -> application:get_env(nestd, store_dir, "data").

path(Key) ->
    Parts = [P || P <- string:split(Key, "/", all), P =/= "", P =/= "..", P =/= "."],
    filename:join([dir() | Parts]).

%% Unconditional put: atomic rename, no lock, no read-back.
%% Version is a monotonic-ish unique integer; CAS callers use the
%% version returned by get/1, so exact sequence does not matter.
put(Key, Value) ->
    Ver = erlang:unique_integer([positive, monotonic]),
    write(Key, Ver, Value), {ok, Ver}.

%% Expected = none (must not exist) | integer version.
put_cas(Key, Value, none) ->
    P = path(Key), ok = ensure_parent(P),
    Tmp = tmp_name(P),
    ok = write_sync(Tmp, term_to_binary({1, Value})),
    Result = case file:make_link(Tmp, P) of
                 ok -> sync_dir(filename:dirname(P)), {ok, 1};
                 {error, eexist} -> {error, conflict};
                 {error, Reason} -> {error, Reason}
             end,
    file:delete(Tmp),
    Result;
put_cas(Key, Value, Expected) when is_integer(Expected) ->
    with_key_lock(Key, fun() ->
        case read(Key) of
            {ok, Expected, _} ->
                write(Key, Expected + 1, Value), {ok, Expected + 1};
            _ -> {error, conflict}
        end end).

get(Key) -> read(Key).

%% Raw binary objects (deploy bundles, assets snapshots).
put_binary(Key, Bin) ->
    P = path(Key), ok = ensure_parent(P),
    Tmp = tmp_name(P),
    ok = write_sync(Tmp, Bin),
    ok = file:rename(Tmp, P),
    sync_dir(filename:dirname(P)),
    ok.

get_binary(Key) ->
    case file:read_file(path(Key)) of
        {ok, Bin} -> {ok, Bin};
        {error, enoent} -> not_found;
        {error, Reason} -> {error, Reason}
    end.
delete(Key) ->
    P = path(Key), R = file:delete(P),
    sync_dir(filename:dirname(P)),
    case R of ok -> ok; {error, enoent} -> ok; E -> E end.

%% Recursive walk, no wildcard interpretation: keys containing
%% *, ?, [ ] list/delete correctly (bug 4).
list(Prefix) ->
    Base = path(Prefix),
    Files = walk(Base),
    [string:prefix(F, dir() ++ "/") || F <- Files,
                                       string:prefix(F, dir() ++ "/") =/= nomatch].
walk(Base) ->
    case file:list_dir(Base) of
        {ok, Names} ->
            lists:append([begin P = filename:join(Base, N),
                                case filelib:is_dir(P) of
                                    true -> walk(P);
                                    false -> [P] end end || N <- Names]);
        _ -> case filelib:is_regular(Base) of true -> [Base]; false -> [] end
    end.

read(Key) ->
    case file:read_file(path(Key)) of
        {ok, Bin} ->
            try {Ver, Val} = binary_to_term(Bin, [safe]),
                 {ok, Ver, Val}
            catch _:_ -> {error, {corrupt, Key}} end;
        {error, enoent} -> not_found;
        {error, Reason} -> {error, {store_read, Key, Reason}}
    end.

write(Key, Ver, Value) ->
    P = path(Key), ok = ensure_parent(P),
    Tmp = tmp_name(P),
    ok = write_sync(Tmp, term_to_binary({Ver, Value})),
    ok = file:rename(Tmp, P),
    sync_dir(filename:dirname(P)),
    ok.

%% fsync tmp before rename/link; 0600 file, 0700 store root.
write_sync(Path, Bin) ->
    {ok, Fd} = file:open(Path, [write, raw, binary]),
    ok = file:write(Fd, Bin),
    ok = file:sync(Fd),
    ok = file:close(Fd),
    _ = file:change_mode(Path, 8#600),
    ok.

ensure_parent(P) ->
    ok = filelib:ensure_dir(P),
    _ = file:change_mode(dir(), 8#700),
    ok.

sync_dir(Dir) ->
    case file:open(Dir, [read, raw]) of
        {ok, Fd} -> _ = file:sync(Fd), file:close(Fd), ok;
        _ -> ok
    end.

tmp_name(P) ->
    P ++ ".tmp." ++ integer_to_list(erlang:unique_integer([positive])) ++
        "." ++ integer_to_list(erlang:system_time(microsecond)).

%% Per-key lock: only same-key CAS contenders serialise.
with_key_lock(Key, Fun) ->
    Hash = integer_to_list(erlang:phash2(Key, 16#ffffffff), 16),
    Lock = filename:join([dir(), ".locks", Hash ++ ".lock"]),
    ok = filelib:ensure_dir(filename:join([dir(), ".locks", "x"])),
    acquire(Lock, 0),
    try Fun() after file:del_dir(Lock) end.

%% Exponential backoff with jitter: 1,2,4,... capped 25 ms + rand.
acquire(_Lock, Attempt) when Attempt > 400 -> error(store_lock_timeout);
acquire(Lock, Attempt) ->
    case file:make_dir(Lock) of
        ok -> ok;
        {error, eexist} ->
            Base = min(25, 1 bsl min(Attempt, 5)),
            timer:sleep(Base + rand:uniform(Base)),
            acquire(Lock, Attempt + 1);
        {error, enoent} ->
            ok = filelib:ensure_dir(filename:join([dir(), ".locks", "x"])),
            acquire(Lock, Attempt + 1)
    end.
