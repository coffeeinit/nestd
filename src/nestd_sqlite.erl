%% SQLite API over port to sqlite3 CLI.
%% v1.1.0: persistent pooled port process per DbFile (one sqlite3
%% process kept alive, requests serialised through it with an
%% end-marker), instead of spawn-per-batch. Falls back to the
%% one-shot port when the pool cannot start / dies / times out.
%% Typed {error, sqlite3_not_found} when binary absent.
%% SQL is operator-trusted; never interpolate untrusted input.
-module(nestd_sqlite).
-export([available/0, exec_batch/2, query/2, pool_size/0]).
%% v1.2.0: pool of N persistent sqlite3 ports per Db (WAL parallel readers).
pool_size() -> application:get_env(nestd, sqlite_pool_size, 4).

-define(POOL, nestd_sqlite_pool).
-define(MARKER, "__nestd_end_9f3b__").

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
            case pooled(DbFile, Exe, Sql) of
                {ok, _} = Ok -> Ok;
                {error, pool_unavailable} ->
                    %% Pool never started: nothing was sent, the
                    %% one-shot path is safe. Any failure AFTER
                    %% sending is ambiguous and NEVER re-executed.
                    run_oneshot(DbFile, Exe, Sql);
                {error, _} = E -> E
            end
    end.

%% ---- persistent pool -------------------------------------------
pool_table() ->
    case ets:info(?POOL) of
        undefined ->
            try ets:new(?POOL, [named_table, public, set])
            catch error:badarg -> ?POOL end;
        _ -> ?POOL
    end.

pooled(DbFile, Exe, Sql) ->
    pool_table(),
    Slot = erlang:phash2(self(), pool_size()),
    Key = {DbFile, Slot},
    Pid = case ets:lookup(?POOL, Key) of
              [{Key, P}] ->
                  case is_process_alive(P) of
                      true -> P;
                      false -> start_pool(Key, DbFile, Exe)
                  end;
              [] -> start_pool(Key, DbFile, Exe)
          end,
    case Pid of
        pool_unavailable -> {error, pool_unavailable};
        _ ->
            Ref = make_ref(),
            Pid ! {self(), Ref, Sql},
            receive
                {Ref, Result} -> Result
            after 11000 ->
                exit(Pid, kill),
                ets:delete(?POOL, {DbFile, Slot}),
                {error, {ambiguous, timeout}}
            end
    end.

start_pool(Key, DbFile, Exe) ->
    Parent = self(),
    Pid = spawn(fun() -> pool_init(Parent, Key, DbFile, Exe) end),
    receive {Pid, ready} -> ets:insert(?POOL, {Key, Pid}), Pid
    after 5000 -> exit(Pid, kill), pool_unavailable
    end.

pool_init(_Parent, Key, DbFile, Exe) ->
    Port = open_port({spawn_executable, Exe},
                     [{args, ["-batch", "-bail", DbFile]},
                      binary, exit_status, stderr_to_stdout]),
    %% WAL + NORMAL sync: durable across process crash, no fsync
    %% per commit (the pooled-connection win).
    port_command(Port, "PRAGMA journal_mode=WAL;\n"
                       "PRAGMA busy_timeout=5000;\n"
                       "PRAGMA synchronous=NORMAL;\n"
                       ".print " ?MARKER "\n"),
    _ = collect_until(Port, <<>>, deadline(), max_output_bytes()),
    _Parent ! {self(), ready},
    pool_loop(Port, Key).

%% Output cap (sqlite_max_output_bytes, default 64MiB) and a
%% total 10s deadline, not per-chunk inactivity. Over cap the
%% pooled port is killed and its pool slot dropped, so the
%% next request starts a fresh sqlite3: a poisoned/oversized
%% result never wedges the pool.
max_output_bytes() ->
    case application:get_env(nestd, sqlite_max_output_bytes,
                             67108864) of
        I when is_integer(I), I > 0 -> I;
        _ -> 67108864
    end.

deadline() -> erlang:monotonic_time(millisecond) + 10000.

pool_loop(Port, Key) ->
    receive
        {From, Ref, Sql} ->
            Cmd = iolist_to_binary(
                    [Sql, "\n.print ", ?MARKER, "\n"]),
            case (catch port_command(Port, Cmd)) of
                true ->
                    case collect_until(Port, <<>>, deadline(),
                                       max_output_bytes()) of
                        {ok, Out} -> From ! {Ref, {ok, Out}},
                                     pool_loop(Port, Key);
                        {error, output_too_large, Cap} ->
                            %% Drop the slot before replying so
                            %% the next request cannot be sent
                            %% to this dying pool process.
                            kill_port(Port),
                            drop_slot(Key),
                            From ! {Ref,
                                    {error,
                                     {output_too_large, Cap}}},
                            exit(sqlite_output_too_large);
                        {error, timeout, _Out} ->
                            kill_port(Port),
                            drop_slot(Key),
                            From ! {Ref, {error, {ambiguous, timeout}}},
                            exit(sqlite_timeout);
                        {error, Code, Out} ->
                            drop_slot(Key),
                            From ! {Ref, {error, {sqlite_exit, Code, Out}}},
                            exit(sqlite_died)
                    end;
                _ -> drop_slot(Key),
                     From ! {Ref, {error, {ambiguous, port_dead}}},
                     exit(port_dead)
            end
    after 300000 ->
        drop_slot(Key),
        catch port_close(Port), ok
    end.

drop_slot(Key) ->
    case ets:info(?POOL) of
        undefined -> ok;
        _ -> ets:delete_object(?POOL, {Key, self()}), ok
    end.

collect_until(Port, Acc, Deadline, Cap) ->
    Marker = list_to_binary(?MARKER),
    case binary:split(Acc, Marker) of
        [Out, _Rest] ->
            case byte_size(Out) > Cap of
                true -> {error, output_too_large, Cap};
                false -> {ok, strip_trailing_newline(Out)}
            end;
        [_] when byte_size(Acc) > Cap ->
            {error, output_too_large, Cap};
        [_] ->
            Remaining = Deadline -
                        erlang:monotonic_time(millisecond),
            if Remaining =< 0 -> {error, timeout, Acc};
               true ->
                   receive
                       {Port, {data, Data}} ->
                           collect_until(
                             Port, <<Acc/binary, Data/binary>>,
                             Deadline, Cap);
                       {Port, {exit_status, Code}} ->
                           {error, Code, Acc}
                   after Remaining -> {error, timeout, Acc}
                   end
            end
    end.

kill_port(Port) ->
    case erlang:port_info(Port, os_pid) of
        {os_pid, Pid} ->
            _ = os:cmd("kill -9 " ++ integer_to_list(Pid) ++
                       " 2>/dev/null"),
            ok;
        _ -> ok
    end,
    catch port_close(Port),
    ok.

strip_trailing_newline(Bin) ->
    Size = byte_size(Bin),
    case Size > 0 andalso binary:at(Bin, Size - 1) =:= $\n of
        true -> binary:part(Bin, 0, Size - 1);
        false -> Bin
    end.

%% ---- one-shot fallback ------------------------------------------
run_oneshot(DbFile, Exe, Sql) ->
    Port = open_port({spawn_executable, Exe},
                     [{args, ["-batch", "-bail", DbFile,
                              "PRAGMA busy_timeout=5000; " ++
                              binary_to_list(Sql)]},
                      binary, exit_status, stderr_to_stdout]),
    collect(Port, <<>>, deadline(), max_output_bytes()).

collect(Port, Acc, Deadline, Cap) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    if Remaining =< 0 ->
           kill_port(Port), {error, {ambiguous, timeout}};
       byte_size(Acc) > Cap ->
           kill_port(Port), {error, {output_too_large, Cap}};
       true ->
           receive
               {Port, {data, Data}} ->
                   collect(Port, <<Acc/binary, Data/binary>>,
                           Deadline, Cap);
               {Port, {exit_status, 0}} -> {ok, Acc};
               {Port, {exit_status, Code}} ->
                   {error, {sqlite_exit, Code, Acc}}
           after Remaining ->
               kill_port(Port), {error, {ambiguous, timeout}}
           end
    end.
