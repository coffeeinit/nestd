%% Backup store dir -> tar -> chunked snap; restore drill into
%% target dir and verify file count + checksums (snap layer).
-module(nestd_backup).
-export([backup/1, restore/2]).

backup(OutFile) ->
    Dir = nestd_store:dir(),
    %% Never back up credentials or lock files.
    Files = [F || F <- filelib:wildcard(filename:join(Dir, "**")),
                  filelib:is_regular(F),
                  filename:basename(F) =/= ".lock",
                  filename:basename(F) =/= "operator.secret",
                  filename:basename(F) =/= "queues.lock"],
    Tmp = OutFile ++ ".tar.tmp",
    Rel = [{string:prefix(F, Dir ++ "/"), F} || F <- Files],
    case erl_tar:create(Tmp, Rel) of
        ok ->
            {ok, Bin} = file:read_file(Tmp),
            file:delete(Tmp),
            ok = write_atomic_sync(OutFile,
                                   nestd_snap:pack_binary(Bin)),
            {ok, #{files => length(Files), bytes => byte_size(Bin)}};
        {error, Reason} -> {error, {tar_failed, Reason}}
    end.

restore(InFile, TargetDir) ->
    %% Restore only into an empty/nonexistent dir (no merging
    %% over a live store), verified after extract.
    case file:list_dir(TargetDir) of
        {ok, [_ | _]} -> {error, {restore_target_not_empty, TargetDir}};
        _ -> restore_empty(InFile, TargetDir)
    end.
restore_empty(InFile, TargetDir) ->
    case file:read_file(InFile) of
        {error, Reason} -> {error, Reason};
        {ok, Packed} ->
            case nestd_snap:unpack_binary(Packed) of
                {error, Reason} -> {error, Reason};
                {ok, TarBin} ->
                    Tmp = InFile ++ ".restore.tmp",
                    ok = file:write_file(Tmp, TarBin),
                    ok = filelib:ensure_dir(filename:join(TargetDir, "x")),
                    Result = erl_tar:extract(Tmp, [{cwd, TargetDir}]),
                    file:delete(Tmp),
                    case Result of
                        ok ->
                            Files = [F || F <- filelib:wildcard(
                                                filename:join(TargetDir, "**")),
                                          filelib:is_regular(F)],
                            {ok, #{files => length(Files)}};
                        {error, Reason} -> {error, {extract_failed, Reason}}
                    end
            end
    end.

write_atomic_sync(Path, Bin) ->
    ok = filelib:ensure_dir(Path),
    Tmp = Path ++ ".tmp." ++
          integer_to_list(erlang:unique_integer([positive])),
    {ok, Fd} = file:open(Tmp, [write, raw, binary]),
    ok = file:write(Fd, Bin),
    ok = file:sync(Fd),
    ok = file:close(Fd),
    _ = file:change_mode(Tmp, 8#600),
    ok = file:rename(Tmp, Path),
    case file:open(filename:dirname(Path), [read, raw]) of
        {ok, DFd} -> _ = file:sync(DFd), file:close(DFd), ok;
        _ -> ok
    end.
