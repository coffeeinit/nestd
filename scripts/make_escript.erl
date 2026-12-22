%% Build bin/nestd: single-file escript archive embedding all
%% ebin beams + nestd.app. Run via `make escript`.
-module(make_escript).
-export([main/0, main/1]).

main() -> main([]).

main(_) ->
    %% Beam allowlist: only src modules + escript entry. Test,
    %% parity and bench beams in ebin/ never ship.
    Allowed = ["nestd"] ++
        [filename:basename(F, ".erl")
         || F <- filelib:wildcard("src/*.erl")],
    Beams = [F || F <- filelib:wildcard("ebin/*.beam"),
                  lists:member(filename:basename(F, ".beam"), Allowed)],
    Files = [{"nestd/ebin/" ++ filename:basename(F), read(F)}
             || F <- Beams] ++
            [{"nestd/ebin/nestd.app", read("ebin/nestd.app")}],
    ok = filelib:ensure_dir("bin/x"),
    ok = escript:create("bin/nestd",
                        [shebang,
                         {emu_args, "-escript main nestd"},
                         {archive, Files, []}]),
    ok = file:change_mode("bin/nestd", 8#755),
    io:format("bin/nestd: ~p beams embedded~n", [length(Beams)]),
    halt(0).

read(Path) ->
    {ok, Bin} = file:read_file(Path),
    Bin.
