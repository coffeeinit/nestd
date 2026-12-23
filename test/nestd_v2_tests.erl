-module(nestd_v2_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertMatch(P,A), (fun() -> case (A) of P -> ok; Other -> error({assertMatch, ?LINE, Other}) end end)()).

setup() ->
    Dir = "/tmp/nestd-v2-test-" ++ os:getpid() ++ "-" ++ integer_to_list(erlang:system_time(microsecond)),
    Assets = Dir ++ "-assets",
    ok = filelib:ensure_dir(filename:join(Assets, "x")),
    ok = file:write_file(filename:join(Assets, "index.html"), <<"<h1>hi</h1>">>),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent, true}]),
    application:set_env(nestd, http_port, 0, [{persistent, true}]),
    application:set_env(nestd, data_auth, false, [{persistent,true}]),
    application:set_env(nestd, ws_port, 0, [{persistent, true}]),
    application:set_env(nestd, idle_ms, 60000, [{persistent, true}]),
    application:set_env(nestd, lease_ttl_ms, 300, [{persistent, true}]),
    application:set_env(nestd, assets_dir, Assets, [{persistent, true}]),
    application:set_env(nestd, operator_secret, <<"test-secret-0123456789">>, [{persistent, true}]),
    application:set_env(nestd, rpc_bindings, #{"agents" => "agent"}, [{persistent, true}]),
    {ok, _} = application:ensure_all_started(nestd),
    {ok, _} = application:ensure_all_started(inets),
    Dir.

run() ->
    Dir = setup(),
    Tests = [fleet_claim_50, fleet_takeover_epoch,
             pressure_latch_rebalance_drain, deploy_flip_rollback,
             ws_park_wake, pubsub_presence, rpc_binding, assets_guard,
             multiapp_isolation, sql_tables, sqlite_batch, waker_once,
             telemetry_metrics, auth_sign_replay, backup_restore,
             sim_invariants, container_firewall, http_v2_routes,
             fleet_lease_fence],
    Results = [begin io:format("test ~p ... ", [T]),
                     try ?MODULE:T(), io:format("ok~n"), ok
                     catch C:R:St -> io:format("FAIL ~p:~p ~p~n", [C,R,St]), fail end
               end || T <- Tests],
    application:stop(nestd),
    case lists:member(fail, Results) of
        true -> {error, failures};
        false -> io:format("all ~p v2 tests passed~n", [length(Tests)]), ok
    end.

fleet_claim_50() ->
    Parent = self(),
    [spawn(fun() ->
        R = nestd_fleet:claim_cell("agent", "contended",
                                      "node-" ++ integer_to_list(N)),
        Parent ! {claim, R}
     end) || N <- lists:seq(1, 50)],
    Results = [receive {claim, R} -> R after 10000 -> timeout end
               || _ <- lists:seq(1, 50)],
    Winners = [R || {ok, _} = R <- Results],
    ?assertEqual(1, length(Winners)),
    ?assertEqual([{ok, 1}], Winners).

fleet_takeover_epoch() ->
    {ok, 1} = nestd_fleet:claim_cell("agent", "takeover", "nodeA"),
    ?assertMatch({error, {owned_by, "nodeA", 1}},
                 nestd_fleet:claim_cell("agent", "takeover", "nodeB")),
    {ok, _} = nestd_fleet:force_expire_cell("agent", "takeover"),
    ?assertEqual({ok, 2}, nestd_fleet:claim_cell("agent", "takeover", "nodeB")),
    {ok, Rec} = nestd_fleet:owner("agent", "takeover"),
    ?assertEqual("nodeB", maps:get(node, Rec)),
    ?assertEqual(2, maps:get(epoch, Rec)).

pressure_latch_rebalance_drain() ->
    {L1, none} = nestd_pressure:latch(nestd_pressure:new_latch(), 0.5),
    {L2, shed_soft} = nestd_pressure:latch(L1, 0.85),
    {_L3, shed_soft} = nestd_pressure:latch(L2, 0.70), %% hysteresis holds
    {L4, none} = nestd_pressure:latch(L2, 0.60),
    {_L5, shed_hard} = nestd_pressure:latch(L4, 0.99),
    Now = erlang:system_time(millisecond),
    ?assertEqual(none, nestd_pressure:rebalance(
        [{"a", 50, 100, 1, Now}, {"b", 51, 100, 1, Now}])),
    ?assertMatch({move, "a", _}, nestd_pressure:rebalance(
        [{"a", 90, 100, 1, Now}, {"b", 10, 100, 1, Now}])),
    ?assertEqual(none, nestd_pressure:rebalance(
        [{"a", 90, 100, 1, Now - 60000}, {"b", 10, 100, 1, Now}])),
    ?assertEqual(none, nestd_pressure:rebalance(
        [{"a", 90, 100, 1, Now}, {"b", 10, 100, 2, Now}])),
    ok = nestd_pressure:set_drain("node1"),
    {ok, _} = nestd_pressure:drain_token(),
    ?assertEqual(not_ready, nestd_pressure:readiness("node1", "node1", false)),
    ?assertEqual(ready, nestd_pressure:readiness("node1", "node1", true)),
    ?assertEqual(ready, nestd_pressure:readiness("node2", "node1", false)),
    {ok, _} = nestd_router:send("agent", "shedme", <<"x">>),
    {ok, Shed} = nestd_pressure:enforce_cap(0),
    ?assert(Shed >= 1).

deploy_flip_rollback() ->
    Dir = "/tmp/nestd-app-" ++ integer_to_list(erlang:unique_integer([positive])),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    ok = file:write_file(filename:join(Dir, "nestd.yml"), <<"name: demo\n">>),
    ok = file:write_file(filename:join(Dir, "index.html"), <<"<h1>v1</h1>">>),
    ?assertEqual({ok, 1}, nestd_deploy:deploy(Dir)),
    ?assertEqual({error, invalid_bundle}, nestd_deploy:deploy("/tmp/no-such-dir-xyz")),
    ?assertEqual(1, nestd_deploy:current_generation()),
    ok = file:write_file(filename:join(Dir, "index.html"), <<"<h1>v2</h1>">>),
    ?assertEqual({ok, 2}, nestd_deploy:deploy(Dir)),
    {ok, Bundle} = nestd_deploy:fetch_bundle(2),
    ?assert(byte_size(Bundle) > 0),
    ?assertEqual({ok, 1}, nestd_deploy:rollback()),
    ?assertEqual(1, nestd_deploy:current_generation()).

ws_park_wake() ->
    {ok, Sock} = gen_tcp:connect("127.0.0.1", nestd_ws:port(),
                                 [binary, {active, false}, {packet, raw}]),
    Key = base64:encode(<<"0123456789abcdef">>),
    Req = <<"GET /ws/agent/ws1 HTTP/1.1\r\nHost: localhost\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            "Sec-WebSocket-Key: ", Key/binary, "\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n">>,
    ok = gen_tcp:send(Sock, Req),
    {ok, Resp} = gen_tcp:recv(Sock, 0, 5000),
    ?assert(binary:match(Resp, <<"101">>) =/= nomatch),
    Expected = nestd_ws:accept_key(Key),
    ?assert(binary:match(Resp, Expected) =/= nomatch),
    timer:sleep(100),
    %% Parked: cell shed while socket held.
    ?assert(not lists:member({"agent", "ws1"}, nestd_router:list_resident())),
    ok = gen_tcp:send(Sock, masked_frame(<<"hello-ws">>)),
    {ok, Frame} = gen_tcp:recv(Sock, 0, 5000),
    {ok, 1, Payload, _} = nestd_ws:decode_frame(Frame),
    ?assert(binary:match(Payload, <<"hello-ws">>) =/= nomatch),
    gen_tcp:close(Sock).

masked_frame(Payload) ->
    Mask = <<1, 2, 3, 4>>,
    Masked = << <<(B bxor binary:at(Mask, I rem 4))>>
                || {I, B} <- lists:enumerate(0, binary_to_list(Payload)) >>,
    <<16#81, (16#80 bor byte_size(Payload)), Mask/binary, Masked/binary>>.

pubsub_presence() ->
    ok = nestd_pubsub:subscribe("room1"),
    ?assert(lists:member(self(), nestd_pubsub:presence("room1"))),
    {ok, N} = nestd_pubsub:publish("room1", <<"hi">>),
    ?assert(N >= 1),
    receive {nestd_pubsub, "room1", <<"hi">>} -> ok
    after 2000 -> error(pubsub_timeout) end,
    ok = nestd_pubsub:unsubscribe("room1").

rpc_binding() ->
    {ok, State} = nestd_rpc:call("agents", "rpc1", <<"ping">>),
    ?assertEqual(1, maps:get(count, State)),
    ?assertMatch({error, {unknown_binding, _}},
                 nestd_rpc:call("nope", "x", <<"y">>)).

assets_guard() ->
    {ok, <<"text/html">>, Bin} = nestd_assets:serve("index.html"),
    ?assert(binary:match(Bin, <<"hi">>) =/= nomatch),
    ?assertEqual({error, traversal}, nestd_assets:serve("../secret")),
    ?assertEqual({error, not_found}, nestd_assets:serve("nope.txt")).

multiapp_isolation() ->
    {ok, A} = nestd_multiapp:send("appA", "agent", "same", <<"a">>),
    {ok, B} = nestd_multiapp:send("appB", "agent", "same", <<"b">>),
    {ok, A2} = nestd_multiapp:send("appA", "agent", "same", <<"a2">>),
    ?assertEqual(1, maps:get(count, A)),
    ?assertEqual(1, maps:get(count, B)),
    ?assertEqual(2, maps:get(count, A2)),
    Apps = nestd_multiapp:list_apps(),
    ?assert(lists:member("appA", Apps) andalso lists:member("appB", Apps)).

sql_tables() ->
    ok = nestd_sql:create_table("db1", "users"),
    {ok, 1} = nestd_sql:insert("db1", "users", #{<<"name">> => <<"jana">>, <<"role">> => <<"admin">>}),
    {ok, 2} = nestd_sql:insert("db1", "users", #{<<"name">> => <<"bob">>, <<"role">> => <<"user">>}),
    {ok, [Row]} = nestd_sql:select("db1", "users", #{<<"role">> => <<"admin">>}),
    ?assertEqual(<<"jana">>, maps:get(<<"name">>, Row)),
    {ok, 1} = nestd_sql:delete("db1", "users", #{<<"name">> => <<"bob">>}),
    {ok, Rows} = nestd_sql:select("db1", "users"),
    ?assertEqual(1, length(Rows)).

sqlite_batch() ->
    case nestd_sqlite:available() of
        false ->
            ?assertEqual({error, sqlite3_not_found},
                         nestd_sqlite:exec_batch("/tmp/x.db", ["select 1"]));
        true ->
            Db = "/tmp/nestd-sqlite-" ++
                 integer_to_list(erlang:unique_integer([positive])) ++ ".db",
            {ok, _} = nestd_sqlite:exec_batch(Db,
                ["create table t (name text, n integer)",
                 "insert into t values ('jana', 42)",
                 "insert into t values ('bob', 7)"]),
            {ok, Out} = nestd_sqlite:query(Db,
                "select name from t where n > 10"),
            ?assert(binary:match(Out, <<"jana">>) =/= nomatch),
            file:delete(Db)
    end.

waker_once() ->
    Past = erlang:system_time(millisecond) - 1000,
    ok = nestd_waker:set_hint("agent", "wake1", Past, <<"wake-up">>),
    {ok, 1} = nestd_waker:scan_now(),
    {ok, 0} = nestd_waker:scan_now(),
    {ok, State} = nestd_router:get_state("agent", "wake1"),
    ?assertEqual(1, maps:get(count, State)).

telemetry_metrics() ->
    ok = nestd_telemetry:inc(test_counter),
    ok = nestd_telemetry:observe(test_latency, 5),
    Snap = nestd_telemetry:snapshot(),
    ?assert(maps:get(<<"test_counter">>, Snap, 0) >= 1),
    ?assert(maps:is_key(<<"test_latency_le_10ms">>, Snap)),
    {ok, {{_, 200, _}, _, Body}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/metrics"),
    ?assert(binary:match(iolist_to_binary(Body), <<"test_counter">>) =/= nomatch).

auth_sign_replay() ->
    Secret = <<"test-secret-0123456789">>,
    Ts = erlang:system_time(second),
    Nonce = <<"nonce-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    Sig = nestd_auth:sign(Secret, <<"GET">>, <<"/operator/status">>, <<>>,
                          Ts, Nonce, nestd_auth:audience()),
    Headers = [{"x-nestd-ts", integer_to_list(Ts)},
               {"x-nestd-nonce", binary_to_list(Nonce)},
               {"x-nestd-signature", binary_to_list(Sig)}],
    {ok, {{_, 200, _}, _, _}} =
        httpc:request(get, {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/operator/status", Headers}, [], []),
    {ok, {{_, 401, _}, _, _}} =
        httpc:request(get, {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/operator/status", Headers}, [], []),
    {ok, {{_, 401, _}, _, _}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/operator/status").

backup_restore() ->
    Out = "/tmp/nestd-backup-" ++
          integer_to_list(erlang:unique_integer([positive])) ++ ".nsnap",
    {ok, #{files := N}} = nestd_backup:backup(Out),
    ?assert(N > 0),
    Target = Out ++ "-restore",
    {ok, #{files := M}} = nestd_backup:restore(Out, Target),
    ?assertEqual(N, M).

sim_invariants() ->
    [{ok, _} = nestd_sim:run(Seed, 1000) || Seed <- [1, 7, 42, 99, 12345]],
    ?assertMatch({violation, {two_owners, _}}, nestd_sim:run_broken(42, 1000)).

container_firewall() ->
    Rules = nestd_container:firewall_rules(
        #{allow => [<<"151.101.0.223:443">>], enable_internet => false}),
    Text = iolist_to_binary(lists:join(<<"\n">>, Rules)),
    ?assert(binary:match(Text, <<"policy drop">>) =/= nomatch),
    ?assert(binary:match(Text, <<"10.0.0.0/8 drop">>) =/= nomatch),
    ?assert(binary:match(Text, <<"169.254.0.0/16 drop">>) =/= nomatch),
    ?assert(binary:match(Text, <<"151.101.0.223">>) =/= nomatch),
    %% Private deny comes before allow.
    {DenyPos, _} = binary:match(Text, <<"10.0.0.0/8">>),
    {AllowPos, _} = binary:match(Text, <<"151.101.0.223">>),
    ?assert(DenyPos < AllowPos),
    Rules2 = nestd_container:firewall_rules(#{enable_internet => true}),
    Text2 = iolist_to_binary(lists:join(<<"\n">>, Rules2)),
    ?assert(binary:match(Text2, <<"192.168.0.0/16 drop">>) =/= nomatch),
    ?assertMatch({error, {invalid_config, _}},
                 nestd_container:validate_config(#{vcpu => 0})),
    ?assertEqual(ok, nestd_container:validate_config(#{vcpu => 2, mem_mib => 512})),
    %% Default backend docker: typed unavailable without daemon.
    ?assertMatch({error, {docker_unavailable, _}},
                 nestd_container:start("testvm", #{class => "agent",
                     operator => true, docker_socket => "/tmp/no-docker-here.sock"})),
    %% Unknown backend rejected typed; docker/podman/fake only.
    ?assertMatch({error, {unsupported_backend, bogus}},
                 nestd_container:start("testvm", #{class => "agent",
                     backend => bogus})),
    ?assertEqual({error, not_found}, nestd_container:status("testvm")),
    ?assertEqual({error, not_found}, nestd_container:exec("testvm", "echo hi")).

http_v2_routes() ->
    {ok, {{_, 200, _}, _, Health}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/health"),
    ?assert(binary:match(iolist_to_binary(Health), <<"1.4.0">>) =/= nomatch),
    {ok, {{_, 200, _}, _, Asset}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/assets/index.html"),
    ?assert(binary:match(iolist_to_binary(Asset), <<"hi">>) =/= nomatch),
    {ok, {{_, 200, _}, _, Gen}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/deploy/current"),
    ?assert(binary:match(iolist_to_binary(Gen), <<"generation">>) =/= nomatch),
    {ok, {{_, 200, _}, _, Owner}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/fleet/owner/agent/takeover"),
    ?assert(binary:match(iolist_to_binary(Owner), <<"nodeB">>) =/= nomatch),
    {ok, {{_, 200, _}, _, _}} = httpc:request(post,
        {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/pubsub/room1/publish", [],
         "application/json", <<"{\"message\":\"yo\"}">>}, [], []),
    {ok, {{_, 200, _}, _, Rpc}} = httpc:request(post,
        {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/rpc/agents/http-rpc", [],
         "application/json", <<"{\"message\":\"ping\"}">>}, [], []),
    ?assert(binary:match(iolist_to_binary(Rpc), <<"count">>) =/= nomatch).

fleet_lease_fence() ->
    ?assertEqual(true, nestd_fleet:accepting()),
    %% Another node takes over lease record; renew must fail and
    %% fleet self-fences (supervisor restarts it fenced).
    {ok, _} = nestd_store:put("nodes/node1/lease",
        #{node => "other-node",
          expires_ms => erlang:system_time(millisecond) + 60000,
          ttl_ms => 300}),
    timer:sleep(600),
    ?assertEqual(false, nestd_fleet:accepting()),
    %% Restore: clear lease, restart fleet child.
    nestd_store:delete("nodes/node1/lease"),
    supervisor:terminate_child(nestd_sup, nestd_fleet),
    {ok, _} = supervisor:restart_child(nestd_sup, nestd_fleet),
    timer:sleep(100),
    ?assertEqual(true, nestd_fleet:accepting()).
