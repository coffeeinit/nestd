%% Backup store dir -> tar -> chunked snap; restore drill into
%% target dir and verify file count + checksums (snap layer).
-module(nestd_backup).
-export([backup/1, restore/2]).

backup(OutFile) ->
    Dir = nestd_store:dir(),
    Files = [F || F <- filelib:wildcard(filename:join(Dir, "**")),
                  filelib:is_regular(F),
                  filename:basename(F) =/= ".lock"],
    Tmp = OutFile ++ ".tar.tmp",
    Rel = [{string:prefix(F, Dir ++ "/"), F} || F <- Files],
    case erl_tar:create(Tmp, Rel) of
        ok ->
            {ok, Bin} = file:read_file(Tmp),
            file:delete(Tmp),
            ok = file:write_file(OutFile, nestd_snap:pack_binary(Bin)),
            {ok, #{files => length(Files), bytes => byte_size(Bin)}};
        {error, Reason} -> {error, {tar_failed, Reason}}
    end.

restore(InFile, TargetDir) ->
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
