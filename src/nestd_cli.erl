%% CLI: dev | diagnose | cell ... | logs | alarms |
%% deploy | kv | queue | sql | object | backup.
%% parse/1 + dispatch/1 are the testable core (no halt);
%% main/1 is the escript entry and keeps prior behaviour.
-module(nestd_cli).
-export([main/1, parse/1, dispatch/1, help/0, operator_dispatch/1,
         operator_dispatch/2]).

help() ->
    "usage: nestd <command>\n"
    "  dev | diagnose | alarms\n"
    "  cell send <class> <id> <msg> | cell list | cell inspect <class> <id>\n"
    "  logs <class> <id>\n"
    "  deploy <dir> | deploy current | deploy rollback | deploy list | deploy prune <keep>\n"
    "  cell delete <class> <id> | cell gc --dry-run | version\n"
    "  kv get <ns> <key> | kv put <ns> <key> <value> | kv delete <ns> <key> | kv list <ns>\n"
    "  queue push <q> <msg> | queue pull <q> | queue ack <q> <id> <delivery_token> | queue nack <q> <id> <delivery_token> | queue dlq <q>\n"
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
parse(["deploy", "prune"]) -> {error, {usage, ["deploy", "prune"]}};
parse(["deploy", Dir]) -> {ok, {deploy, Dir}};
parse(["kv", "get", Ns, K]) -> {ok, {kv_get, Ns, K}};
parse(["kv", "put", Ns, K, V]) -> {ok, {kv_put, Ns, K, V}};
parse(["kv", "delete", Ns, K]) -> {ok, {kv_delete, Ns, K}};
parse(["kv", "list", Ns]) -> {ok, {kv_list, Ns}};
parse(["queue", "push", Q, Msg]) -> {ok, {queue_push, Q, Msg}};
parse(["queue", "pull", Q]) -> {ok, {queue_pull, Q}};
parse(["queue", "ack", Q, Id, Token]) ->
    parse_id({queue_ack, Q, list_to_binary(Token)}, Id);
parse(["queue", "nack", Q, Id, Token]) ->
    parse_id({queue_nack, Q, list_to_binary(Token)}, Id);
%% Tokenless legacy form parses, then fails typed (not usage):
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
parse(["backup", "restore"]) ->
    {error, {usage, ["backup", "restore"]}};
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
dispatch(deploy_current) ->
    case nestd_deploy:current() of
        {ok, Rec} -> {ok, Rec};
        none -> {ok, none};
        {error, _} = E -> E
    end;
dispatch(deploy_rollback) -> nestd_deploy:rollback();
dispatch(deploy_list) -> {ok, nestd_deploy:list_generations()};
dispatch({deploy_prune, Keep}) -> nestd_deploy:prune(Keep);
dispatch({cell_delete, C, I}) -> nestd_router:delete_cell(C, I);
dispatch(cell_gc_dry_run) -> nestd_router:gc_dry_run();
dispatch(version) -> {ok, "nestd " ++ version()};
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
        {ok, Id, Body, Token} -> {ok, {Id, Body, Token}};
        {error, _} = E -> E
    end;
dispatch({queue_ack, Q, Token, Id}) ->
    ensure_queue(), wrap_ok(nestd_queue:ack(Q, Id, Token));
dispatch({queue_nack, Q, Token, Id}) ->
    ensure_queue(), wrap_ok(nestd_queue:nack(Q, Id, Token));
dispatch({queue_ack, _Q, _Id}) -> {error, delivery_token_required};
dispatch({queue_nack, _Q, _Id}) -> {error, delivery_token_required};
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
    case nestd_objects:put(B, K, list_to_binary(Text)) of
        ok -> {ok, ok};
        {error, _} = E -> E
    end;
dispatch({object_get, B, K}) ->
    case nestd_objects:get(B, K) of
        {ok, Bin} -> {ok, Bin};
        not_found -> {error, not_found};
        E -> E
    end;
dispatch({object_head, B, K}) ->
    case nestd_objects:head(B, K) of
        {ok, _} = Ok -> Ok;
        not_found -> {error, not_found};
        {error, _} = E -> E
    end;
dispatch({object_list, B}) -> {ok, nestd_objects:list(B)};
dispatch({object_delete, B, K}) ->
    case nestd_objects:delete(B, K) of
        ok -> {ok, ok};
        {error, _} = E -> E
    end;
dispatch({backup, File}) -> nestd_backup:backup(File);
dispatch({backup_restore, File, Dir}) -> nestd_backup:restore(File, Dir);
dispatch(Other) -> {error, {not_dispatchable, Other}}.

wrap(ok) -> {ok, ok};
wrap(E) -> E.
wrap_ok(ok) -> {ok, ok};
wrap_ok({error, _} = E) -> E;
wrap_ok(Other) -> {ok, Other}.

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
%% /1 = unknown caller: least privilege (path-restricted).
operator_dispatch(Args) -> operator_dispatch(Args, operator).
operator_dispatch(Args, Role) ->
    case operator_path_allowed(Args, Role) of
        ok -> operator_dispatch_allowed(Args);
        {error, _} = E ->
            {error, iolist_to_binary(io_lib:format("~p", [E]))}
    end.
%% When no separate data token is configured, the operator secret
%% doubles as the data credential: path-taking operator commands
%% (backup/restore/deploy) are restricted to the store dir so a
%% data-credential holder cannot read/write arbitrary paths.
%% With NESTD_DATA_TOKEN set, operator is a distinct credential
%% and paths are unrestricted.
%% Admin (incl. legacy operator-secret HMAC) is unrestricted;
%% lesser roles keep the store-dir restriction in fallback mode.
operator_path_allowed(_Args, admin) -> ok;
operator_path_allowed(Args, _Role) ->
    case nestd_auth:data_token() of
        none ->
            Paths = case Args of
                        ["backup", "restore", F, D] -> [F, D];
                        ["backup", F] -> [F];
                        ["deploy", D] when D =/= "current",
                                           D =/= "rollback",
                                           D =/= "list",
                                           D =/= "prune" -> [D];
                        _ -> []
                    end,
            Store = filename:absname(nestd_store:dir()),
            case [P || P <- Paths,
                       not lists:prefix(Store ++ "/",
                                        filename:absname(P))] of
                [] -> ok;
                [Bad | _] -> {error, {path_outside_store_dir, Bad,
                                      set_NESTD_DATA_TOKEN_to_allow}}
            end;
        _ -> ok
    end.
operator_dispatch_allowed(Args) ->
    try operator_run(Args)
    catch C:R -> {error, iolist_to_binary(
                     io_lib:format("~p:~p", [C, R]))}
    end.

operator_run(["version"]) ->
    {ok, list_to_binary("nestd " ++ version())};
operator_run(["help"]) -> {ok, list_to_binary(help())};
operator_run(["diagnose"]) ->
    Key = "probe/local-" ++
          integer_to_list(erlang:system_time(microsecond)) ++ "-" ++
          integer_to_list(erlang:unique_integer([positive])),
    {ok, 1} = nestd_store:put_cas(Key, a, none),
    Cas = nestd_store:put_cas(Key, b, none),
    {ok, iolist_to_binary(io_lib:format(
        "nestd ~s (daemon)~n"
        "local CAS probe: ~p (expect conflict)~n"
        "docker socket: ~s available: ~p~n"
        "features: ~p~n"
        "sqlite3 binary: ~p~n"
        "fleet lease: ~p accepting: ~p~n"
        "deploy generation: ~p~n"
        "resident cells: ~p~n"
        "secrets: ~p~n",
        [version(), Cas, nestd_docker:default_socket(), nestd_docker:available(),
         nestd_features:all(), os:find_executable("sqlite3"),
         nestd_fleet:lease_status(), nestd_fleet:accepting(),
         nestd_deploy:current_generation(),
         nestd_router:list_resident(), nestd_secrets:diagnose()]))};
operator_run(["alarms"]) ->
    {ok, iolist_to_binary(io_lib:format("~p", [nestd_waker:hints()]))};
operator_run(["cell", "send", Class, Id, Msg]) ->
    case nestd_router:send(Class, Id, list_to_binary(Msg)) of
        {ok, State} ->
            {ok, nestd_json:encode(#{ok => true,
                                     count => maps:get(count, State)})};
        {error, Reason} ->
            {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end;
operator_run(["cell", "list"]) ->
    Resident = [[list_to_binary(C), list_to_binary(I)]
                || {C, I} <- nestd_router:list_resident()],
    {ok, nestd_json:encode(#{status => <<"ok">>, service => <<"nestd">>,
                             version => list_to_binary(version()),
                             resident => Resident})};
operator_run(["cell", "inspect", Class, Id]) ->
    {ok, State} = case nestd_router:get_state(Class, Id) of
                      {ok, S} -> {ok, S};
                      {error, R} -> error(R)
                  end,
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
%% Fallback to standalone ONLY on connect-refused before anything
%% was sent. Any HTTP response, timeout after send, or malformed
%% reply is a hard error (never re-run the command standalone:
%% it may already have executed in the daemon).
daemon_try(Args) ->
    case os:getenv("NESTD_DAEMON") of
        "0" -> fallback;
        _ ->
            Port = nestd_http:port(),
            case gen_tcp:connect("127.0.0.1", Port,
                                 [binary, {active, false}, {packet, raw}],
                                 250) of
                {ok, Sock} -> daemon_call(Sock, Args, Port);
                {error, econnrefused} -> fallback;
                {error, Reason} -> {error, {daemon_connect, Reason}}
            end
    end.

daemon_call(Sock, Args, Port) ->
    Body = nestd_json:encode(
             #{args => [list_to_binary(A) || A <- Args]}),
    Headers = operator_headers(Body, Port),
    Req = iolist_to_binary(
        ["POST /operator/cli HTTP/1.1\r\nHost: 127.0.0.1\r\n",
         "Content-Type: application/json\r\nContent-Length: ",
         integer_to_binary(byte_size(Body)), "\r\n", Headers,
         "Connection: close\r\n\r\n", Body]),
    Result = case gen_tcp:send(Sock, Req) of
                 ok -> recv_all(Sock, <<>>);
                 {error, R} -> {error, {daemon_send, R}}
             end,
    gen_tcp:close(Sock),
    case Result of
        {ok, Resp} -> daemon_response(Resp);
        {error, timeout, _Partial} -> {error, daemon_timeout};
        {error, _} = E -> E
    end.

daemon_response(Resp) ->
    case binary:split(Resp, <<"\r\n\r\n">>) of
        [Head, RespBody] ->
            Status = case binary:split(Head, <<" ">>, [global]) of
                         [_, Code | _] -> (catch binary_to_integer(Code));
                         _ -> 0
                     end,
            case {Status, (catch nestd_json:decode(RespBody))} of
                {200, #{<<"ok">> := true, <<"output">> := Out}} ->
                    io:format("~s~n", [Out]), halt(0);
                {200, #{<<"ok">> := false, <<"error">> := Err}} ->
                    io:format(standard_error, "error: ~s~n", [Err]),
                    halt(1);
                _ -> {error, {daemon_bad_response, Status}}
            end;
        _ -> {error, daemon_bad_response}
    end.

%% The HMAC payload includes the daemon's node id as
%% audience (cross-node replay guard), fetched from the
%% unauthenticated health endpoint before signing. Fallback
%% is the locally configured node id (default "node1").
daemon_node(Port) ->
    case gen_tcp:connect("127.0.0.1", Port,
                         [binary, {active, false}, {packet, raw}],
                         1000) of
        {ok, Sock} ->
            _ = gen_tcp:send(
                  Sock, "GET /.well-known/nestd/health HTTP/1.1\r\n"
                        "Host: 127.0.0.1\r\n"
                        "Connection: close\r\n\r\n"),
            Resp = recv_health(Sock, <<>>),
            gen_tcp:close(Sock),
            case binary:split(Resp, <<"\r\n\r\n">>) of
                [_Head, RespBody] ->
                    case (catch nestd_json:decode(RespBody)) of
                        #{<<"node">> := Node} when is_binary(Node),
                                                   Node =/= <<>> ->
                            Node;
                        _ -> nestd_auth:audience()
                    end;
                _ -> nestd_auth:audience()
            end;
        {error, _} -> nestd_auth:audience()
    end.

recv_health(Sock, Acc) ->
    case gen_tcp:recv(Sock, 0, 2000) of
        {ok, Data} -> recv_health(Sock, <<Acc/binary, Data/binary>>);
        _ -> Acc
    end.

operator_headers(Body, Port) ->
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
                                  <<"/operator/cli">>, Body, Ts, Nonce,
                                  daemon_node(Port)),
            ["x-nestd-ts: ", integer_to_binary(Ts), "\r\n",
             "x-nestd-nonce: ", Nonce, "\r\n",
             "x-nestd-signature: ", Sig, "\r\n"]
    end.

recv_all(Sock, Acc) ->
    case gen_tcp:recv(Sock, 0, 10000) of
        {ok, Data} -> recv_all(Sock, <<Acc/binary, Data/binary>>);
        {error, closed} when Acc =/= <<>> -> {ok, Acc};
        {error, timeout} -> {error, timeout, Acc};
        {error, Reason} -> {error, {daemon_recv, Reason}}
    end.

%% Entry: dev/help run locally; every other command tries the
%% daemon first (fast), standalone app-start fallback.
main(["dev"]) -> standalone_main(["dev"]);
main(["help"]) -> io:format("~s", [help()]), halt(0);
main(["--help"]) -> io:format("~s", [help()]), halt(0);
main(Args) ->
    case daemon_try(Args) of
        fallback -> standalone_main(Args);
        {error, Reason} ->
            io:format(standard_error, "error: ~p~n", [Reason]),
            halt(1)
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
    io:format("resident cells: ~p~nsecrets: ~p~n",
              [nestd_router:list_resident(), nestd_secrets:diagnose()]),
    halt(0);
standalone_main(["cell", "send", Class, Id, Msg]) ->
    http_cli(post, "/cell/" ++ uri_string:quote(Class) ++ "/" ++
             uri_string:quote(Id) ++ "/message",
             nestd_json:encode(#{message => list_to_binary(Msg)}));
standalone_main(["cell", "list"]) ->
    http_cli(get, "/health", <<>>);
standalone_main(["cell", "inspect", Class, Id]) ->
    http_cli(get, "/cell/" ++ uri_string:quote(Class) ++ "/" ++
             uri_string:quote(Id) ++ "/state", <<>>);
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
                    io:format(standard_error, "error: ~p~n", [Reason]), halt(1)
            end;
        {error, _} ->
            io:format(standard_error, "~s", [help()]),
            halt(1)
    end.

base() -> "http://127.0.0.1:" ++ integer_to_list(nestd_http:port()).
%% Data-route client: Bearer data token (NESTD_DATA_TOKEN, else
%% operator secret fallback), status checked, errors to stderr
%% with exit 1 -- never a silent success-shaped print.
http_cli(Method, Path, Body) ->
    {ok, _} = application:ensure_all_started(inets),
    Headers = case data_bearer() of
                  none -> [];
                  Token -> [{"Authorization", "Bearer " ++ Token}]
              end,
    Req = case Method of
              get -> {base() ++ Path, Headers};
              post -> {base() ++ Path, Headers,
                       "application/json", Body}
          end,
    case httpc:request(Method, Req, [{timeout, 10000}],
                       [{body_format, binary}]) of
        {ok, {{_, Code, _}, _, Resp}} when Code >= 200, Code < 300 ->
            io:format("~s~n", [Resp]), halt(0);
        {ok, {{_, Code, _}, _, Resp}} ->
            io:format(standard_error, "error: http ~p ~s~n",
                      [Code, Resp]),
            halt(1);
        {error, Reason} ->
            io:format(standard_error, "error: ~p~n", [Reason]),
            halt(1)
    end.
data_bearer() ->
    Envs = ["NESTD_DATA_TOKEN", "NESTD_ADMIN_TOKEN",
            "NESTD_OPERATOR_TOKEN", "NESTD_OPERATOR_SECRET"],
    case [V || E <- Envs, (V = os:getenv(E)) =/= false] of
        [T | _] -> T;
        [] ->
            Dir = os:getenv("NESTD_STORE_DIR", "data"),
            case file:read_file(
                   filename:join(Dir, "operator.secret")) of
                {ok, Bin} -> string:trim(binary_to_list(Bin));
                _ -> none
            end
    end.

version() ->
    _ = application:load(nestd),
    case application:get_key(nestd, vsn) of
        {ok, Vsn} -> Vsn;
        undefined -> "unknown"
    end.
