%% v1.2.0 optimisation: operator dispatch, SQL append-log/cache,
%% parallel snapshot, CAS exclusive create, sqlite pool, WS unmask.
-module(nestd_v8_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).

run() ->
    Dir = "/tmp/nestd-v8-test-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    application:set_env(nestd, http_port, 0, [{persistent,true}]),
    application:set_env(nestd, data_auth, false, [{persistent,true}]),
    application:set_env(nestd, ws_port, 0, [{persistent,true}]),
    application:unset_env(nestd, operator_secret),
    _ = application:stop(nestd),
    [case whereis(M) of undefined -> ok;
         Pid -> unlink(Pid), exit(Pid, kill) end
     || M <- [nestd_router, nestd_http, nestd_ws, nestd_queue,
              nestd_workflow, nestd_cron, nestd_container,
              nestd_fleet, nestd_pubsub, nestd_waker,
              nestd_telemetry, nestd_auth, nestd_kv_fast,
              nestd_js_worker, nestd_python_worker, nestd_pg,
              nestd_cache, nestd_backpressure, nestd_breaker,
              nestd_ratelimit, nestd_trace]],
    timer:sleep(200),
    {ok, _} = application:ensure_all_started(nestd),
    {ok, _} = application:ensure_all_started(inets),
    Tests = [operator_cli, sql_append_cache, snap_parallel,
             cas_exclusive, sqlite_pool, ws_unmask, version_120],
    [begin io:format("v8 ~p~n", [T]), ok = ?MODULE:T() end || T <- Tests],
    io:format("v8: ~p tests pass~n", [length(Tests)]), ok.

operator_cli() ->
    {ok, <<"nestd 1.4.0">>} = nestd_cli:operator_dispatch(["version"]),
    {ok, _} = nestd_cli:operator_dispatch(["kv","put","opns","k","v1"]),
    {ok, <<"v1">>} = nestd_cli:operator_dispatch(["kv","get","opns","k"]),
    {ok, CellOut} = nestd_cli:operator_dispatch(
                      ["cell","send","agent","op1","hi"]),
    ?assert(binary:match(CellOut, <<"\"ok\":true">>) =/= nomatch),
    {ok, ListOut} = nestd_cli:operator_dispatch(["cell","list"]),
    ?assert(binary:match(ListOut, <<"\"status\":\"ok\"">>) =/= nomatch),
    {error, _} = nestd_cli:operator_dispatch(["kv","get","opns","nope"]),
    %% HTTP operator endpoint end-to-end
    Body = nestd_json:encode(#{args => [<<"version">>]}),
    Secret = nestd_auth:secret(),
    Ts = erlang:system_time(second), Nonce = <<"v8-nonce-1">>,
    Sig = nestd_auth:sign(Secret, <<"POST">>, <<"/operator/cli">>, Body,
                          Ts, Nonce, nestd_auth:audience()),
    Hdrs = [{"x-nestd-ts", integer_to_list(Ts)},
            {"x-nestd-nonce", binary_to_list(Nonce)},
            {"x-nestd-signature", binary_to_list(Sig)}],
    {ok, {{_, 200, _}, _, Resp}} = httpc:request(
        post, {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/operator/cli", Hdrs,
               "application/json", Body}, [], []),
    ?assert(binary:match(list_to_binary(Resp), <<"nestd 1.4.0">>) =/= nomatch),
    ok.

sql_append_cache() ->
    Db = "v8db",
    ok = nestd_sql:create_table(Db, "t"),
    [{ok, I} = nestd_sql:insert(Db, "t", #{id => I}) || I <- lists:seq(1, 50)],
    {ok, Rows} = nestd_sql:select(Db, "t"),
    ?assertEqual(lists:seq(1, 50), [maps:get(id, R) || R <- Rows]),
    {ok, [#{id := 25}]} = nestd_sql:select(Db, "t", #{id => 25}),
    %% cache invalidation: external log append visible on next load
    Log = filename:join([nestd_store:dir(), "sql", Db, "log.bin"]),
    Frame = term_to_binary({insert, "t", #{id => 51}}),
    {ok, Fd} = file:open(Log, [append, raw, binary]),
    ok = file:write(Fd, <<(byte_size(Frame)):32, Frame/binary>>),
    ok = file:close(Fd),
    {ok, Rows2} = nestd_sql:select(Db, "t"),
    ?assertEqual(51, length(Rows2)),
    ok.

snap_parallel() ->
    Data = << <<I:32, (binary:copy(<<"chunk-data-">>, 6000))/binary>>
              || I <- lists:seq(1, 64) >>,
    Packed = nestd_snap:pack_binary(Data),
    {ok, Data} = nestd_snap:unpack_binary(Packed),
    {ok, <<>>} = nestd_snap:unpack_binary(nestd_snap:pack_binary(<<>>)),
    ok.

cas_exclusive() ->
    Key = "v8/cas/" ++ integer_to_list(erlang:unique_integer([positive])),
    Parent = self(),
    Pids = [spawn(fun() -> Parent ! {self(), nestd_store:put_cas(Key, I, none)} end)
            || I <- lists:seq(1, 100)],
    Rs = [receive {P, R} -> R end || P <- Pids],
    ?assertEqual(1, length([1 || {ok, 1} <- Rs])),
    ?assertEqual(99, length([1 || {error, conflict} <- Rs])),
    {ok, 2} = nestd_store:put_cas(Key, winner2, 1),
    {error, conflict} = nestd_store:put_cas(Key, stale, 1),
    ok.

sqlite_pool() ->
    case nestd_sqlite:available() of
        false -> ok;
        true ->
            Db = "/tmp/nestd-v8-pool-" ++ os:getpid() ++ ".db",
            file:delete(Db),
            [{ok, _} = nestd_sqlite:exec_batch(
                Db, ["create table if not exists t(x)",
                     "insert into t values(1)"]) || _ <- lists:seq(1, 10)],
            {ok, Out} = nestd_sqlite:query(Db, "select count(*) from t"),
            ?assertEqual(<<"10">>, Out),
            ok
    end.

ws_unmask() ->
    Payload = <<"hello websocket world!!">>,
    Mask = <<1, 2, 3, 4>>,
    Masked = << <<(B bxor binary:at(Mask, I rem 4))>>
                 || {I, B} <- lists:enumerate(0, binary_to_list(Payload)) >>,
    Frame = <<16#81, (16#80 bor byte_size(Payload)), Mask/binary, Masked/binary>>,
    {ok, 1, Payload, <<>>} = nestd_ws:decode_frame(Frame),
    ok.

version_120() ->
    ?assertEqual({ok, "nestd 1.4.0"}, nestd_cli:dispatch(version)), ok.
