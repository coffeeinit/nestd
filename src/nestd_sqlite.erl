%% Batched SQLite API over port to sqlite3 CLI: one port call per
%% transaction batch (the own-package method: batch, don't hop per
%% query). Typed {error, sqlite3_not_found} when binary absent.
%% SQL is operator-trusted; never interpolate untrusted input.
-module(nestd_sqlite).
-export([available/0, exec_batch/2, query/2]).

available() -> os:find_executable("sqlite3") =/= false.

exec_batch(DbFile, Statements) ->
    Sql = iolist_to_binary(
        ["BEGIN;\n", [[S, ";\n"] || S <- Statements], "COMMIT;\n"]),
    run(DbFile, Sql).

query(DbFile, Sql) ->
    run(DbFile, iolist_to_binary([Sql, ";"])).

run(DbFile, Sql) ->
    case os:find_executable("sqlite3") of
        false -> {error, sqlite3_not_found};
        Exe ->
            Port = open_port({spawn_executable, Exe},
                             [{args, ["-batch", "-bail", DbFile,
                                      binary_to_list(Sql)]},
                              binary, exit_status, stderr_to_stdout]),
            collect(Port, <<>>)
    end.

collect(Port, Acc) ->
    receive
        {Port, {data, Data}} -> collect(Port, <<Acc/binary, Data/binary>>);
        {Port, {exit_status, 0}} -> {ok, Acc};
        {Port, {exit_status, Code}} -> {error, {sqlite_exit, Code, Acc}}
    after 10000 ->
        catch port_close(Port), {error, timeout}
    end.
