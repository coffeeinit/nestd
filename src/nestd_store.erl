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
%% v1.2.1 chaos hardening (slice B):
%%  - Typed errors, never badmatch crashes: disk-full / readonly /
%%    path-is-a-directory surface as {error,{store_write,Key,R}},
%%    {error,{store_delete,Key,R}}, {error,{invalid_key,Key}},
%%    {error,{store_lock_timeout,Key}}. Tmp files are cleaned up
%%    on every failure path.
%%  - CAS against a corrupt file is {error,{corrupt,Key}}, not
%%    conflict (a retry loop must not spin or resurrect it).
%%  - Keys with "." / ".." components are rejected instead of
%%    silently aliased onto a different key (a/../b =/= a/b).
%%  - list/1 hides in-flight / kill-9-orphaned *.tmp.* files and
%%    the .locks directory: no ghost keys after a crash.
%%  - Per-key lock carries an owner file (os pid + erlang pid +
%%    token). A lock whose owner process is dead (kill -9 during
%%    CAS) is stolen atomically via rename, so one crash cannot
%%    wedge a key forever; a live owner is never stolen from.
-module(nestd_store).
-export([dir/0, put/2, put_cas/3, get/1, delete/1, list/1,
         put_binary/2, get_binary/1]).

dir() ->
    Dir = case application:get_env(nestd, store_dir, "data") of
              B when is_binary(B) -> binary_to_list(B);
              L -> L
          end,
    %% A trailing slash breaks list/1 prefix matching (every
    %% key silently vanished, SEP-A run_kv); normalise it away.
    case Dir of
        "/" -> "/";
        _ -> string:trim(Dir, trailing, "/")
    end.

%% Key validation: non-empty relative path, no "." / ".."
%% components, no NUL, each component fits a filename.
valid_key(Key) when is_list(Key), Key =/= "" ->
    Parts = string:split(Key, "/", all),
    lists:all(fun(P) -> P =/= "" andalso P =/= "." andalso
                        P =/= ".." andalso length(P) =< 255 andalso
                        not lists:member(0, P)
              end, Parts);
valid_key(_) -> false.

path(Key) ->
    Parts = [P || P <- string:split(Key, "/", all), P =/= ""],
    filename:join([dir() | Parts]).

%% Unconditional put: atomic rename, no lock, no read-back.
%% Version is a monotonic-ish unique integer; CAS callers use the
%% version returned by get/1, so exact sequence does not matter.
put(Key, Value) ->
    case valid_key(Key) of
        false -> {error, {invalid_key, Key}};
        true ->
            Ver = erlang:unique_integer([positive, monotonic]),
            case write(Key, Ver, Value) of
                ok -> {ok, Ver};
                {error, _} = E -> E
            end
    end.

%% Expected = none (must not exist) | integer version.
put_cas(Key, Value, none) ->
    case valid_key(Key) of
        false -> {error, {invalid_key, Key}};
        true -> put_cas_none(Key, Value)
    end;
put_cas(Key, Value, Expected) when is_integer(Expected) ->
    case valid_key(Key) of
        false -> {error, {invalid_key, Key}};
        true ->
            with_key_lock(Key, fun() ->
                case read(Key) of
                    {ok, Expected, _} ->
                        case write(Key, Expected + 1, Value) of
                            ok -> {ok, Expected + 1};
                            {error, _} = E -> E
                        end;
                    {error, _} = E -> E;
                    _ -> {error, conflict}
                end end)
    end;
put_cas(Key, _Value, _Expected) -> {error, {invalid_key, Key}}.

put_cas_none(Key, Value) ->
    P = path(Key),
    case filelib:is_dir(P) of
        true -> {error, {store_write, Key, eisdir}};
        false ->
            case ensure_parent(P) of
                {error, R} -> {error, {store_write, Key, R}};
                ok ->
                    Tmp = tmp_name(P),
                    Result =
                        case write_sync(Tmp, term_to_binary({1, Value})) of
                            {error, R} -> {error, {store_write, Key, R}};
                            ok ->
                                case file:make_link(Tmp, P) of
                                    ok ->
                                        sync_dir(filename:dirname(P)),
                                        {ok, 1};
                                    {error, eexist} -> {error, conflict};
                                    {error, R} ->
                                        {error, {store_write, Key, R}}
                                end
                        end,
                    file:delete(Tmp),
                    Result
            end
    end.

get(Key) ->
    case valid_key(Key) of
        false -> {error, {invalid_key, Key}};
        true -> read(Key)
    end.

%% Raw binary objects (deploy bundles, assets snapshots).
put_binary(Key, Bin) when is_binary(Bin) ->
    case valid_key(Key) of
        false -> {error, {invalid_key, Key}};
        true ->
            P = path(Key),
            case ensure_parent(P) of
                {error, R} -> {error, {store_write, Key, R}};
                ok ->
                    Tmp = tmp_name(P),
                    Result =
                        case write_sync(Tmp, Bin) of
                            {error, R} -> {error, {store_write, Key, R}};
                            ok ->
                                case file:rename(Tmp, P) of
                                    ok ->
                                        sync_dir(filename:dirname(P)), ok;
                                    {error, R} ->
                                        {error, {store_write, Key, R}}
                                end
                        end,
                    case Result of ok -> ok; _ -> file:delete(Tmp) end,
                    Result
            end
    end;
put_binary(Key, _) -> {error, {invalid_key, Key}}.

get_binary(Key) ->
    case valid_key(Key) of
        false -> {error, {invalid_key, Key}};
        true ->
            case file:read_file(path(Key)) of
                {ok, Bin} -> {ok, Bin};
                {error, enoent} -> not_found;
                {error, Reason} -> {error, {store_read, Key, Reason}}
            end
    end.

delete(Key) ->
    case valid_key(Key) of
        false -> {error, {invalid_key, Key}};
        true ->
            P = path(Key),
            case file:delete(P) of
                ok -> sync_dir(filename:dirname(P)), ok;
                {error, enoent} -> ok;
                {error, Reason} -> {error, {store_delete, Key, Reason}}
            end
    end.

%% Recursive walk, no wildcard interpretation: keys containing
%% *, ?, [ ] list/delete correctly (bug 4). In-flight and
%% crash-orphaned tmp files and the lock directory are internal
%% and never listed as keys.
list(Prefix) ->
    Trimmed = string:trim(Prefix, trailing, "/"),
    case Trimmed =:= "" orelse valid_key(Trimmed) of
        false -> [];
        true -> list_valid(Trimmed)
    end.
list_valid(Trimmed) ->
    Base = case Trimmed of
               "" -> dir();
               _ -> path(Trimmed)
           end,
    Files = walk(Base),
    [K || F <- Files,
          K <- [string:prefix(F, dir() ++ "/")],
          K =/= nomatch,
          not is_tmp_name(filename:basename(K)),
          not lists:prefix(".locks/", K)].
walk(Base) ->
    case file:list_dir(Base) of
        {ok, Names} ->
            lists:append([begin P = filename:join(Base, N),
                                case filelib:is_dir(P) of
                                    true -> walk(P);
                                    false -> [P] end end
                          || N <- Names, N =/= ".locks"]);
        _ -> case filelib:is_regular(Base) of true -> [Base]; false -> [] end
    end.
is_tmp_name(Name) ->
    case string:split(Name, ".tmp.", all) of
        [_, Rest] ->
            case string:split(Rest, ".", all) of
                [A, B] -> all_digits(A) andalso all_digits(B);
                _ -> false
            end;
        _ -> false
    end.
all_digits(S) -> S =/= "" andalso lists:all(
                     fun(C) -> C >= $0 andalso C =< $9 end, S).

read(Key) ->
    case file:read_file(path(Key)) of
        {ok, Bin} ->
            try {Ver, Val} = binary_to_term(Bin, [safe]),
                 case is_integer(Ver) andalso Ver >= 0 of
                     true -> {ok, Ver, Val};
                     false -> {error, {corrupt, Key}}
                 end
            catch _:_ -> {error, {corrupt, Key}} end;
        {error, enoent} -> not_found;
        {error, Reason} -> {error, {store_read, Key, Reason}}
    end.

write(Key, Ver, Value) ->
    P = path(Key),
    case ensure_parent(P) of
        {error, R} -> {error, {store_write, Key, R}};
        ok ->
            Tmp = tmp_name(P),
            Result =
                case write_sync(Tmp, term_to_binary({Ver, Value})) of
                    {error, R} -> {error, {store_write, Key, R}};
                    ok ->
                        case file:rename(Tmp, P) of
                            ok -> sync_dir(filename:dirname(P)), ok;
                            {error, R} -> {error, {store_write, Key, R}}
                        end
                end,
            case Result of ok -> ok; _ -> file:delete(Tmp) end,
            Result
    end.

%% fsync tmp before rename/link; 0600 file, 0700 store root.
%% Any IO error (enospc, eacces, ...) is returned, tmp removed
%% by the caller.
write_sync(Path, Bin) ->
    case file:open(Path, [write, raw, binary]) of
        {ok, Fd} ->
            Result = case file:write(Fd, Bin) of
                         ok -> file:sync(Fd);
                         {error, _} = E -> E
                     end,
            _ = file:close(Fd),
            case Result of
                ok -> _ = file:change_mode(Path, 8#600), ok;
                {error, R} -> {error, R}
            end;
        {error, R} -> {error, R}
    end.

ensure_parent(P) ->
    case filelib:ensure_dir(P) of
        ok -> _ = file:change_mode(dir(), 8#700), ok;
        {error, R} -> {error, R}
    end.

sync_dir(Dir) ->
    case file:open(Dir, [read, raw]) of
        {ok, Fd} -> _ = file:sync(Fd), file:close(Fd), ok;
        _ -> ok
    end.

tmp_name(P) ->
    P ++ ".tmp." ++ integer_to_list(erlang:unique_integer([positive])) ++
        "." ++ integer_to_list(erlang:system_time(microsecond)).

%% Per-key lock: only same-key CAS contenders serialise.
%% Owner file inside the lock dir identifies the holder so a
%% dead holder's lock can be stolen (kill -9 recovery) while a
%% live holder is never preempted.
with_key_lock(Key, Fun) ->
    Hash = integer_to_list(erlang:phash2(Key, 16#ffffffff), 16),
    Lock = filename:join([dir(), ".locks", Hash ++ ".lock"]),
    Token = integer_to_list(erlang:unique_integer([positive])),
    _ = filelib:ensure_dir(filename:join([dir(), ".locks", "x"])),
    Deadline = erlang:monotonic_time(millisecond) + 15000,
    case acquire(Lock, Token, 0, Deadline) of
        ok ->
            try Fun()
            after release(Lock, Token) end;
        {error, timeout} -> {error, {store_lock_timeout, Key}};
        {error, R} -> {error, {store_lock, Key, R}}
    end.

acquire(Lock, Token, Attempt, Deadline) ->
    case file:make_dir(Lock) of
        ok ->
            Owner = filename:join(Lock, "owner"),
            %% Starttime pins the OS pid to this process instance:
            %% a reused pid (dead writer, new verify VM) must not
            %% look like a live lock owner forever.
            Info = io_lib:format("~s ~s ~s ~s~n",
                                 [os:getpid(), pid_to_list(self()), Token,
                                  proc_starttime(os:getpid())]),
            case file:write_file(Owner, Info) of
                ok -> ok;
                {error, enoent} ->
                    %% Lock dir was stolen/renamed between mkdir
                    %% and owner write (holder descheduled past
                    %% the empty-owner steal age): retry, not fatal.
                    case erlang:monotonic_time(millisecond) >= Deadline of
                        true -> {error, timeout};
                        false -> acquire(Lock, Token, Attempt + 1, Deadline)
                    end;
                {error, R} -> _ = file:del_dir(Lock), {error, R}
            end;
        {error, eexist} ->
            case maybe_steal(Lock, Token) of
                stolen -> acquire(Lock, Token, 0, Deadline);
                held ->
                    case erlang:monotonic_time(millisecond) >= Deadline of
                        true -> {error, timeout};
                        false ->
                            Base = min(8, 1 bsl min(Attempt, 3)),
                            timer:sleep(Base + rand:uniform(Base)),
                            acquire(Lock, Token, Attempt + 1, Deadline)
                    end
            end;
        {error, enoent} ->
            _ = filelib:ensure_dir(filename:join([dir(), ".locks", "x"])),
            case erlang:monotonic_time(millisecond) >= Deadline of
                true -> {error, timeout};
                false -> acquire(Lock, Token, Attempt + 1, Deadline)
            end;
        {error, R} -> {error, R}
    end.

release(Lock, Token) ->
    %% Only remove the lock if it is still ours (it may have been
    %% stolen after a >dead-owner misjudgement; never delete a
    %% successor's lock).
    case read_owner(Lock) of
        {ok, _OsPid, _ErlPid, Token, _Start} ->
            _ = file:delete(filename:join(Lock, "owner")),
            _ = file:del_dir(Lock),
            ok;
        _ -> ok
    end.

read_owner(Lock) ->
    case file:read_file(filename:join(Lock, "owner")) of
        {ok, Bin} ->
            case string:split(string:trim(binary_to_list(Bin)), " ", all) of
                [OsPid, ErlPid, Token] -> {ok, OsPid, ErlPid, Token, "0"};
                [OsPid, ErlPid, Token, Start] ->
                    {ok, OsPid, ErlPid, Token, Start};
                _ -> error
            end;
        _ -> error
    end.

maybe_steal(Lock, Token) ->
    Steal = case read_owner(Lock) of
                {ok, OsPid, ErlPid, _Tok, Start} ->
                    owner_dead(Lock, OsPid, ErlPid, Start);
                error ->
                    %% Holder crashed between mkdir and owner write,
                    %% or owner file is corrupt: steal only once the
                    %% lock is old enough that a live holder would
                    %% certainly have written its owner file.
                    lock_age_sec(Lock) > 2
            end,
    case Steal of
        false -> held;
        true ->
            Trash = Lock ++ ".stale." ++ Token,
            case file:rename(Lock, Trash) of
                ok ->
                    _ = file:delete(filename:join(Trash, "owner")),
                    _ = file:del_dir(Trash),
                    stolen;
                _ -> held
            end
    end.

owner_dead(Lock, OsPid, ErlPid, Start) ->
    case filelib:is_dir("/proc") of
        false -> lock_age_sec(Lock) > 30;
        true ->
            case filelib:is_dir("/proc/" ++ OsPid) of
                false -> true;
                true when Start =/= "0" ->
                    %% Pid exists but is a different process
                    %% instance (reuse after kill -9): owner dead.
                    case proc_starttime(OsPid) of
                        Start -> owner_alive_same_instance(
                                   OsPid, ErlPid);
                        _ -> true
                    end;
                true -> owner_alive_same_instance(OsPid, ErlPid)
            end
    end.

owner_alive_same_instance(OsPid, ErlPid) ->
    case OsPid =:= os:getpid() of
        true ->
            case (catch list_to_pid(ErlPid)) of
                Pid when is_pid(Pid) -> not is_process_alive(Pid);
                _ -> true
            end;
        false -> false
    end.

%% /proc/<pid>/stat field 22 (starttime), "0" if unavailable.
%% comm may contain spaces/parens: parse after the last ") ".
proc_starttime(PidStr) ->
    case file:read_file("/proc/" ++ PidStr ++ "/stat") of
        {ok, Bin} ->
            Str = binary_to_list(Bin),
            case string:split(Str, ") ", trailing) of
                [_, Rest] ->
                    Fields = string:split(Rest, " ", all),
                    case length(Fields) >= 20 of
                        true -> lists:nth(20, Fields);
                        false -> "0"
                    end;
                _ -> "0"
            end;
        _ -> "0"
    end.

lock_age_sec(Lock) ->
    %% POSIX mtime vs system_time: file_info default mtime is
    %% local time, so universal_time() diff broke steal age by
    %% the TZ offset (IST: empty lock never stolen, CAS wedged
    %% to the 15s lock timeout after kill -9).
    case file:read_file_info(Lock, [{time, posix}]) of
        {ok, Info} -> erlang:system_time(second) - element(6, Info);
        _ -> 0
    end.
