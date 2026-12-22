%% CLI: dev | diagnose | cell ... | logs | alarms |
%% deploy | kv | queue | sql | object | backup.
%% parse/1 + dispatch/1 are the testable core (no halt);
%% main/1 is the escript entry and keeps prior behaviour.
-module(nestd_cli).
-export([main/1, parse/1, dispatch/1, help/0, operator_dispatch/1]).

help() ->
    "usage: nestd <command>\n"
    "  dev | diagnose | alarms\n"
    "  cell send <class> <id> <msg> | cell list | cell inspect <class> <id>\n"
    "  logs <class> <id>\n"
    "  deploy <dir> | deploy current | deploy rollback | deploy list | deploy prune <keep>\n"
    "  cell delete <class> <id> | cell gc --dry-run | version\n"
    "  kv get <ns> <key> | kv put <ns> <key> <value> | kv delete <ns> <key> | kv list <ns>\n"
    "  queue push <q> <msg> | queue pull <q> | queue ack <q> <id> | queue nack <q> <id> | queue dlq <q>\n"
    "  sql tables <db> | sql create-table <db> <table> | sql select <db> <table> | sql insert <db> <table> <json>\n"
    "  object put <bucket> <key> <text> | object get <bucket> <key> | object head <bucket> <key> | object list <bucket> | object delete <bucket> <key>\n"
    "  backup <file> | backup restore <file> <dir>\n".

%% parse(Args) -> {ok, Command} | {error, {usage, Args}}
parse(["dev"]) -> {ok, dev};
parse(["diagnose"]) -> {ok, diagnose};
parse(["alarms"]) -> {ok, alarms};
parse(["help"]) -> {ok, help};
parse(["--help"]) -> {ok, help};
parse(["cell", "send", Class, Id, Msg]) -> {ok, {cell_send, Class, Id, Msg}};
parse(["cell", "list"]) -> {ok, cell_list};
parse(["cell", "inspect", Class, Id]) -> {ok, {cell_inspect, Class, Id}};
parse(["logs", Class, Id]) -> {ok, {logs, Class, Id}};
parse(["deploy", "current"]) -> {ok, deploy_current};
parse(["deploy", "rollback"]) -> {ok, deploy_rollback};
parse(["deploy", "list"]) -> {ok, deploy_list};
parse(["deploy", "prune", Keep]) -> parse_id({deploy_prune}, Keep);
parse(["cell", "delete", Class, Id]) -> {ok, {cell_delete, Class, Id}};
parse(["cell", "gc", "--dry-run"]) -> {ok, cell_gc_dry_run};
parse(["version"]) -> {ok, version};
parse(["deploy", Dir]) -> {ok, {deploy, Dir}};
parse(["kv", "get", Ns, K]) -> {ok, {kv_get, Ns, K}};
parse(["kv", "put", Ns, K, V]) -> {ok, {kv_put, Ns, K, V}};
parse(["kv", "delete", Ns, K]) -> {ok, {kv_delete, Ns, K}};
parse(["kv", "list", Ns]) -> {ok, {kv_list, Ns}};
parse(["queue", "push", Q, Msg]) -> {ok, {queue_push, Q, Msg}};
parse(["queue", "pull", Q]) -> {ok, {queue_pull, Q}};
parse(["queue", "ack", Q, Id]) -> parse_id({queue_ack, Q}, Id);
parse(["queue", "nack", Q, Id]) -> parse_id({queue_nack, Q}, Id);
parse(["queue", "dlq", Q]) -> {ok, {queue_dlq, Q}};
parse(["sql", "tables", Db]) -> {ok, {sql_tables, Db}};
parse(["sql", "create-table", Db, T]) -> {ok, {sql_create_table, Db, T}};
parse(["sql", "select", Db, T]) -> {ok, {sql_select, Db, T}};
parse(["sql", "insert", Db, T, Json]) -> {ok, {sql_insert, Db, T, Json}};
parse(["object", "put", B, K, Text]) -> {ok, {object_put, B, K, Text}};
parse(["object", "get", B, K]) -> {ok, {object_get, B, K}};
parse(["object", "head", B, K]) -> {ok, {object_head, B, K}};
parse(["object", "list", B]) -> {ok, {object_list, B}};
parse(["object", "delete", B, K]) -> {ok, {object_delete, B, K}};
parse(["backup", "restore", File, Dir]) -> {ok, {backup_restore, File, Dir}};
parse(["backup", File]) -> {ok, {backup, File}};
parse(Args) -> {error, {usage, Args}}.

parse_id(Tag, Id) ->
    case string:to_integer(Id) of
        {N, ""} -> {ok, erlang:append_element(Tag, N)};
        _ -> {error, {usage, [Id]}}
    end.

%% dispatch(Command | Args) -> {ok, Output} | {error, Reason}
%% Output is a term the caller prints; dispatch never halts.
dispatch(Args) when is_list(Args) ->
    case parse(Args) of
        {ok, Cmd} -> dispatch(Cmd);
        E -> E
    end;
dispatch(help) -> {ok, help()};
dispatch({deploy, Dir}) -> nestd_deploy:deploy(Dir);
dispatch(deploy_current) -> {ok, nestd_deploy:current()};
dispatch(deploy_rollback) -> nestd_deploy:rollback();
dispatch(deploy_list) -> {ok, nestd_deploy:list_generations()};
dispatch({deploy_prune, Keep}) -> nestd_deploy:prune(Keep);
dispatch({cell_delete, C, I}) -> nestd_router:delete_cell(C, I);
dispatch(cell_gc_dry_run) -> nestd_router:gc_dry_run();
dispatch(version) -> {ok, "nestd 1.2.0"};
dispatch({kv_get, Ns, K}) ->
    case nestd_kv:get(Ns, K) of
        {ok, V} -> {ok, V};
        not_found -> {error, not_found}
    end;
dispatch({kv_put, Ns, K, V}) -> {ok, nestd_kv:put(Ns, K, list_to_binary(V))};
dispatch({kv_delete, Ns, K}) -> {ok, nestd_kv:delete(Ns, K)};
dispatch({kv_list, Ns}) ->
    {ok, Keys, Next} = nestd_kv:list_page(Ns, none, 1000),
    {ok, {Keys, Next}};
dispatch({queue_push, Q, Msg}) ->
    ensure_queue(), nestd_queue:push(Q, list_to_binary(Msg));
dispatch({queue_pull, Q}) ->
    ensure_queue(),
    case nestd_queue:pull(Q) of
        empty -> {ok, empty};
        {ok, Id, Body} -> {ok, {Id, Body}}
    end;
dispatch({queue_ack, Q, Id}) -> ensure_queue(), {ok, nestd_queue:ack(Q, Id)};
dispatch({queue_nack, Q, Id}) -> ensure_queue(), {ok, nestd_queue:nack(Q, Id)};
dispatch({queue_dlq, Q}) -> ensure_queue(), {ok, nestd_queue:dlq(Q)};
dispatch({sql_tables, Db}) -> {ok, nestd_sql:tables(Db)};
dispatch({sql_create_table, Db, T}) -> wrap(nestd_sql:create_table(Db, T));
dispatch({sql_select, Db, T}) -> nestd_sql:select(Db, T);
dispatch({sql_insert, Db, T, Json}) ->
    case (catch nestd_json:decode(list_to_binary(Json))) of
        Row when is_map(Row) -> nestd_sql:insert(Db, T, Row);
        _ -> {error, bad_json}
    end;
dispatch({object_put, B, K, Text}) ->
    {ok, nestd_objects:put(B, K, list_to_binary(Text))};
dispatch({object_get, B, K}) ->
    case nestd_objects:get(B, K) of
        {ok, Bin} -> {ok, Bin};
        not_found -> {error, not_found};
        E -> E
    end;
dispatch({object_head, B, K}) -> nestd_objects:head(B, K);
dispatch({object_list, B}) -> {ok, nestd_objects:list(B)};
dispatch({object_delete, B, K}) -> {ok, nestd_objects:delete(B, K)};
dispatch({backup, File}) -> nestd_backup:backup(File);
dispatch({backup_restore, File, Dir}) -> nestd_backup:restore(File, Dir);
dispatch(Other) -> {error, {not_dispatchable, Other}}.

wrap(ok) -> {ok, ok};
wrap(E) -> E.

ensure_queue() ->
    case whereis(nestd_queue) of
        undefined ->
            case nestd_queue:start_link() of
                {ok, _} -> ok;
                {error, {already_started, _}} -> ok
            end;
        _ -> ok
    end.

%% ---- operator dispatch (daemon side, POST /operator/cli) -------
%% Args are strings, same as CLI argv. Returns {ok, OutputBinary}
%% | {error, ReasonBinary}. Runs inside the daemon: no app start,
%% no VM boot per command (v1.2.0 daemon-client mode).
operator_dispatch(Args) ->
    try operator_run(Args)
    catch C:R -> {error, iolist_to_binary(
                     io_lib:format("~p:~p", [C, R]))}
    end.

operator_run(["version"]) -> {ok, <<"nestd 1.2.0">>};
operator_run(["help"]) -> {ok, list_to_binary(help())};
operator_run(["diagnose"]) ->
    Key = "probe/local-" ++
          integer_to_list(erlang:system_time(microsecond)) ++ "-" ++
          integer_to_list(erlang:unique_integer([positive])),
    {ok, 1} = nestd_store:put_cas(Key, a, none),
    Cas = nestd_store:put_cas(Key, b, none),
    {ok, iolist_to_binary(io_lib:format(
        "nestd 1.2.0 (daemon)~n"
        "local CAS probe: ~p (expect conflict)~n"
        "docker socket: ~s available: ~p~n"
        "features: ~p~n"
        "sqlite3 binary: ~p~n"
        "fleet lease: ~p accepting: ~p~n"
        "deploy generation: ~p~n"
        "resident cells: ~p~n",
        [Cas, nestd_docker:default_socket(), nestd_docker:available(),
         nestd_features:all(), os:find_executable("sqlite3"),
         nestd_fleet:lease_status(), nestd_fleet:accepting(),
         nestd_deploy:current_generation(),
         nestd_router:list_resident()]))};
operator_run(["alarms"]) ->
    {ok, iolist_to_binary(io_lib:format("~p", [nestd_waker:hints()]))};
operator_run(["cell", "send", Class, Id, Msg]) ->
    {ok, State} = nestd_router:send(Class, Id, list_to_binary(Msg)),
    {ok, nestd_json:encode(#{ok => true,
                             count => maps:get(count, State)})};
operator_run(["cell", "list"]) ->
    Resident = [[list_to_binary(C), list_to_binary(I)]
                || {C, I} <- nestd_router:list_resident()],
    {ok, nestd_json:encode(#{status => <<"ok">>, service => <<"nestd">>,
                             version => <<"1.2.0">>,
                             resident => Resident})};
operator_run(["cell", "inspect", Class, Id]) ->
    {ok, State} = nestd_router:get_state(Class, Id),
    {ok, nestd_json:encode(#{count => maps:get(count, State),
                             messages => maps:get(messages, State)})};
operator_run(["logs", Class, Id]) ->
    Lines = nestd_log:tail(Class, Id, 50),
    {ok, iolist_to_binary([[L, "\n"] || L <- Lines])};
operator_run(Args) ->
    case parse(Args) of
        {ok, Cmd} ->
            case dispatch(Cmd) of
                {ok, Output} -> {ok, format_output(Output)};
                {error, Reason} ->
                    {error, iolist_to_binary(
                              io_lib:format("~p", [Reason]))}
            end;
        {error, _} -> {error, <<"usage">>}
    end.

format_output(B) when is_binary(B) -> B;
format_output(S) when is_list(S) ->
    case io_lib:printable_list(S) of
        true -> list_to_binary(S);
        false -> iolist_to_binary(io_lib:format("~p", [S]))
    end;
format_output(Term) -> iolist_to_binary(io_lib:format("~p", [Term])).

%% ---- daemon client (CLI side) -----------------------------------
%% If a daemon answers on NESTD_HTTP_PORT, run the command there
%% via POST /operator/cli (raw gen_tcp, no inets/app startup).
%% Connect failure -> standalone fallback (previous behaviour).
%% NESTD_DAEMON=0 forces standalone.
daemon_try(Args) ->
    case os:getenv("NESTD_DAEMON") of
        "0" -> fallback;
        _ ->
            Port = nestd_http:port(),
            case gen_tcp:connect("127.0.0.1", Port,
                                 [binary, {active, false}, {packet, raw}],
                                 250) of
                {ok, Sock} -> daemon_call(Sock, Args);
                {error, _} -> fallback
            end
    end.

daemon_call(Sock, Args) ->
    Body = nestd_json:encode(
             #{args => [list_to_binary(A) || A <- Args]}),
    Headers = operator_headers(Body),
    Req = iolist_to_binary(
        ["POST /operator/cli HTTP/1.1\r\nHost: 127.0.0.1\r\n",
         "Content-Type: application/json\r\nContent-Length: ",
         integer_to_binary(byte_size(Body)), "\r\n", Headers,
         "Connection: close\r\n\r\n", Body]),
    ok = gen_tcp:send(Sock, Req),
    Resp = recv_all(Sock, <<>>),
    gen_tcp:close(Sock),
    case binary:split(Resp, <<"\r\n\r\n">>) of
        [_Head, RespBody] ->
            case (catch nestd_json:decode(RespBody)) of
                #{<<"ok">> := true, <<"output">> := Out} ->
                    io:format("~s~n", [Out]), halt(0);
                #{<<"ok">> := false, <<"error">> := Err} ->
                    io:format("error: ~s~n", [Err]), halt(1);
                _ -> fallback
            end;
        _ -> fallback
    end.

operator_headers(Body) ->
    SecretOpt = case os:getenv("NESTD_OPERATOR_SECRET") of
        false ->
            Dir = os:getenv("NESTD_STORE_DIR", "data"),
            case file:read_file(filename:join(Dir, "operator.secret")) of
                {ok, Bin} -> string:trim(binary_to_list(Bin));
                _ -> false
            end;
        S -> S
    end,
    case SecretOpt of
        false -> "";
        Secret ->
            Ts = erlang:system_time(second),
            Nonce = iolist_to_binary(
                      ["cli-", integer_to_list(erlang:system_time(microsecond)),
                       "-", os:getpid(), "-",
                       integer_to_list(erlang:unique_integer([positive]))]),
            Sig = nestd_auth:sign(list_to_binary(Secret), <<"POST">>,
                                  <<"/operator/cli">>, Body, Ts, Nonce),
            ["x-nestd-ts: ", integer_to_binary(Ts), "\r\n",
             "x-nestd-nonce: ", Nonce, "\r\n",
             "x-nestd-signature: ", Sig, "\r\n"]
    end.

recv_all(Sock, Acc) ->
    case gen_tcp:recv(Sock, 0, 10000) of
        {ok, Data} -> recv_all(Sock, <<Acc/binary, Data/binary>>);
        _ -> Acc
    end.

%% Entry: dev/help run locally; every other command tries the
%% daemon first (fast), standalone app-start fallback.
main(["dev"]) -> standalone_main(["dev"]);
main(["help"]) -> io:format("~s", [help()]), halt(0);
main(["--help"]) -> io:format("~s", [help()]), halt(0);
main(Args) ->
    case daemon_try(Args) of
        fallback -> standalone_main(Args)
    end.

standalone_main(["dev"]) ->
    {ok, _} = application:ensure_all_started(nestd),
    io:format("nestd dev on http://127.0.0.1:~p~n", [nestd_http:port()]),
    receive after infinity -> ok end;
standalone_main(["diagnose"]) ->
    {ok, _} = application:ensure_all_started(nestd),
    %% unique_integer repeats across VM restarts; add wall time
    %% so repeated diagnose runs never collide on the probe key.
    Key = "probe/local-" ++
          integer_to_list(erlang:system_time(microsecond)) ++ "-" ++
          integer_to_list(erlang:unique_integer([positive])),
    {ok, 1} = nestd_store:put_cas(Key, a, none),
    Cas = nestd_store:put_cas(Key, b, none),
    io:format("local CAS probe: ~p (expect conflict)~n", [Cas]),
    io:format("docker socket: ~s available: ~p~n",
              [nestd_docker:default_socket(), nestd_docker:available()]),
    io:format("features: ~p~n", [nestd_features:all()]),
    io:format("sqlite3 binary: ~p~n", [os:find_executable("sqlite3")]),
    io:format("fleet lease: ~p accepting: ~p~n",
              [nestd_fleet:lease_status(), nestd_fleet:accepting()]),
    io:format("deploy generation: ~p~n", [nestd_deploy:current_generation()]),
    io:format("resident cells: ~p~n", [nestd_router:list_resident()]),
    halt(0);
standalone_main(["cell", "send", Class, Id, Msg]) ->
    io:format("~s~n", [http_post("/cell/" ++ Class ++ "/" ++ Id ++ "/message",
                                 nestd_json:encode(#{message => list_to_binary(Msg)}))]),
    halt(0);
standalone_main(["cell", "list"]) ->
    io:format("~s~n", [http_get("/health")]), halt(0);
standalone_main(["cell", "inspect", Class, Id]) ->
    io:format("~s~n", [http_get("/cell/" ++ Class ++ "/" ++ Id ++ "/state")]), halt(0);
standalone_main(["logs", Class, Id]) ->
    {ok, _} = application:ensure_all_started(nestd),
    [io:format("~s~n",[L]) || L <- nestd_log:tail(Class, Id, 50)], halt(0);
standalone_main(["alarms"]) ->
    {ok, _} = application:ensure_all_started(nestd),
    io:format("~p~n", [nestd_waker:hints()]), halt(0);
standalone_main(Args) ->
    case parse(Args) of
        {ok, Cmd} ->
            {ok, _} = application:ensure_all_started(nestd),
            case dispatch(Cmd) of
                {ok, Output} -> io:format("~p~n", [Output]), halt(0);
                {error, Reason} ->
                    io:format("error: ~p~n", [Reason]), halt(1)
            end;
        {error, _} ->
            io:format("~s", [help()]),
            halt(1)
    end.

base() -> "http://127.0.0.1:" ++ integer_to_list(nestd_http:port()).
http_get(Path) ->
    {ok, _} = application:ensure_all_started(inets),
    {ok, {{_, _, _}, _, Body}} = httpc:request(base() ++ Path),
    Body.
http_post(Path, Json) ->
    {ok, _} = application:ensure_all_started(inets),
    {ok, {{_, _, _}, _, Body}} =
        httpc:request(post, {base() ++ Path, [], "application/json", Json}, [], []),
    Body.
