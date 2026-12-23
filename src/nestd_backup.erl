%% Backup store dir -> tar -> chunked snap; restore drill into
%% target dir and verify file count + checksums (snap layer).
%% Never backed up: credentials (operator.secret), lock files
%% and the .locks tree, in-flight *.tmp.* files, symlinks, or
%% the backup output itself when it lives inside the store.
%% Restore validates every tar entry (relative, no "..",
%% regular/directory only) before extracting anything, so a
%% crafted/corrupt backup leaves no partial restore (SEP-C).
-module(nestd_backup).
-export([backup/1, restore/2]).

backup(OutFile) when is_binary(OutFile) ->
    backup(binary_to_list(OutFile));
backup(OutFile) when is_list(OutFile) ->
    Dir = filename:absname(nestd_store:dir()),
    OutAbs = filename:absname(OutFile),
    Files = [F || F <- walk(Dir),
                  not excluded(F, Dir, OutAbs)],
    Tmp = OutFile ++ ".tar.tmp." ++
          integer_to_list(erlang:unique_integer([positive])),
    Rel = [{string:prefix(F, Dir ++ "/"), F} || F <- Files],
    case filelib:ensure_dir(Tmp) of
        {error, Reason} -> {error, {backup_write, Reason}};
        ok ->
            case erl_tar:create(Tmp, Rel) of
                ok ->
                    {ok, Bin} = file:read_file(Tmp),
                    file:delete(Tmp),
                    case write_atomic_sync(
                           OutFile, nestd_snap:pack_binary(Bin)) of
                        ok -> {ok, #{files => length(Files),
                                     bytes => byte_size(Bin)}};
                        {error, _} = E -> E
                    end;
                {error, Reason} ->
                    file:delete(Tmp),
                    {error, {tar_failed, Reason}}
            end
    end;
backup(_) -> {error, invalid_backup_path}.

excluded(F, Dir, OutAbs) ->
    Rel = string:prefix(F, Dir ++ "/"),
    Base = filename:basename(F),
    F =:= OutAbs orelse
    Base =:= ".lock" orelse Base =:= "operator.secret" orelse
    Base =:= "queues.lock" orelse
    lists:prefix(".locks/", Rel) orelse
    is_tmp_name(Base).
is_tmp_name(Name) ->
    case string:split(Name, ".tmp.", all) of
        [_, Rest] ->
            case string:split(Rest, ".", all) of
                [A, B] -> all_digits(A) andalso all_digits(B);
                [A] -> all_digits(A);
                _ -> false
            end;
        _ -> false
    end.
all_digits(S) -> S =/= "" andalso
    lists:all(fun(C) -> C >= $0 andalso C =< $9 end, S).

%% Regular files only, hidden included, symlinks not followed.
walk(Dir) -> walk(Dir, []).
walk(Dir, Acc) ->
    case file:list_dir(Dir) of
        {error, _} -> Acc;
        {ok, Names} ->
            lists:foldl(
              fun(Name, A) ->
                      Path = filename:join(Dir, Name),
                      case file:read_link_info(Path) of
                          {ok, Info} ->
                              case element(3, Info) of
                                  directory -> walk(Path, A);
                                  regular -> [Path | A];
                                  _ -> A
                              end;
                          _ -> A
                      end
              end, Acc, Names)
    end.

restore(InFile, TargetDir) when is_binary(InFile) ->
    restore(binary_to_list(InFile), TargetDir);
restore(InFile, TargetDir) when is_binary(TargetDir) ->
    restore(InFile, binary_to_list(TargetDir));
restore(InFile, TargetDir)
  when is_list(InFile), is_list(TargetDir) ->
    %% Restore only into an empty/nonexistent dir (no merging
    %% over a live store), verified after extract.
    case file:read_link_info(TargetDir) of
        {ok, Info} ->
            case element(3, Info) of
                directory ->
                    case file:list_dir(TargetDir) of
                        {ok, []} -> restore_empty(InFile, TargetDir);
                        {ok, [_ | _]} ->
                            {error,
                             {restore_target_not_empty, TargetDir}};
                        {error, Reason} -> {error, Reason}
                    end;
                _ -> {error, {restore_target_not_dir, TargetDir}}
            end;
        {error, enoent} -> restore_empty(InFile, TargetDir);
        {error, Reason} -> {error, Reason}
    end;
restore(_, _) -> {error, invalid_restore_path}.

restore_empty(InFile, TargetDir) ->
    case file:read_file(InFile) of
        {error, Reason} -> {error, Reason};
        {ok, Packed} ->
            case nestd_snap:unpack_binary(Packed) of
                {error, Reason} -> {error, Reason};
                {ok, TarBin} -> restore_tar(TarBin, TargetDir)
            end
    end.

restore_tar(TarBin, TargetDir) ->
    Tmp = filename:join(
            os:getenv("TMPDIR", "/tmp"),
            "nestd-restore-" ++
            integer_to_list(erlang:unique_integer([positive])) ++
            ".tar"),
    ok = file:write_file(Tmp, TarBin),
    Result = case validate_tar(Tmp) of
                 ok -> extract_tar(Tmp, TargetDir);
                 {error, _} = E -> E
             end,
    file:delete(Tmp),
    Result.

%% Every entry must be a relative regular file/directory with
%% no ".." component; symlink/hardlink/device entries and
%% absolute paths are rejected before anything is extracted.
validate_tar(Tmp) ->
    case erl_tar:table(Tmp, [verbose]) of
        {ok, Entries} ->
            Bad = [Name || {Name, Type, _Size, _Mtime, _Mode,
                            _Uid, _Gid} <- Entries,
                           not safe_entry(Name, Type)],
            case Bad of
                [] -> ok;
                [Name | _] -> {error, {unsafe_backup_entry, Name}}
            end;
        {error, Reason} -> {error, {invalid_backup_tar, Reason}}
    end.
safe_entry(Name, Type) when Type =:= regular; Type =:= directory ->
    Name =/= "" andalso hd(Name) =/= $/ andalso
    not lists:member("..", string:split(Name, "/", all)) andalso
    not lists:member(0, Name);
safe_entry(_Name, _Type) -> false.

extract_tar(Tmp, TargetDir) ->
    case filelib:ensure_dir(filename:join(TargetDir, "x")) of
        {error, Reason} -> {error, Reason};
        ok ->
            case erl_tar:extract(Tmp, [{cwd, TargetDir}]) of
                ok ->
                    Files = walk(filename:absname(TargetDir)),
                    {ok, #{files => length(Files)}};
                {error, Reason} ->
                    %% No partial restore left behind.
                    _ = file:del_dir_r(TargetDir),
                    {error, {extract_failed, Reason}}
            end
    end.

write_atomic_sync(Path, Bin) ->
    case filelib:is_dir(Path) of
        true -> {error, {backup_write, eisdir}};
        false -> write_atomic_sync_file(Path, Bin)
    end.
write_atomic_sync_file(Path, Bin) ->
    case filelib:ensure_dir(Path) of
        {error, Reason} -> {error, {backup_write, Reason}};
        ok ->
            Tmp = Path ++ ".tmp." ++
                  integer_to_list(
                    erlang:unique_integer([positive])),
            case file:open(Tmp, [write, raw, binary]) of
                {error, Reason} -> {error, {backup_write, Reason}};
                {ok, Fd} ->
                    %% 0600 before any bytes land: a backup is
                    %% sensitive data, never briefly readable.
                    _ = file:change_mode(Tmp, 8#600),
                    Result = case file:write(Fd, Bin) of
                                 ok -> file:sync(Fd);
                                 {error, _} = E -> E
                             end,
                    _ = file:close(Fd),
                    case Result of
                        ok ->
                            case file:rename(Tmp, Path) of
                                ok ->
                                    sync_dir(filename:dirname(Path)),
                                    ok;
                                {error, Reason} ->
                                    file:delete(Tmp),
                                    {error, {backup_write, Reason}}
                            end;
                        {error, Reason} ->
                            file:delete(Tmp),
                            {error, {backup_write, Reason}}
                    end
            end
    end.
sync_dir(Dir) ->
    case file:open(Dir, [read, raw]) of
        {ok, DFd} -> _ = file:sync(DFd), file:close(DFd), ok;
        _ -> ok
    end.
