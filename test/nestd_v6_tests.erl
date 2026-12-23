%% v0.6: OTP extras behind feature flags + deepened extra
%% behaviour (alarms, hibernating WS, deploy rollback, drain,
%% rebalance, diagnose, backup, gen_statem gates).
-module(nestd_v6_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertMatch(P,A), (fun() -> case (A) of P -> ok; Other -> error({assertMatch, ?LINE, Other}) end end)()).

run() ->
    Dir = "/tmp/nestd-v6-test-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    application:set_env(nestd, http_port, 0, [{persistent,true}]),
    application:set_env(nestd, data_auth, false, [{persistent,true}]),
    application:set_env(nestd, ws_port, 0, [{persistent,true}]),
    application:set_env(nestd, idle_ms, 60000, [{persistent,true}]),
    application:unset_env(nestd, features),
    %% Prior suites may leave orphan registered processes (app
    %% stopped, router alive): clear them before a clean start.
    _ = application:stop(nestd),
    [case whereis(M) of
         undefined -> ok;
         Pid -> unlink(Pid), exit(Pid, kill)
     end || M <- [nestd_router, nestd_queue, nestd_workflow,
                  nestd_cron, nestd_http, nestd_ws, nestd_container,
                  nestd_fleet, nestd_pubsub, nestd_waker,
                  nestd_telemetry, nestd_auth, nestd_kv_fast,
                  nestd_js_worker, nestd_python_worker, nestd_pg,
                  nestd_cache, nestd_backpressure, nestd_breaker,
                  nestd_ratelimit, nestd_trace]],
    timer:sleep(200),
    {ok, _} = application:ensure_all_started(nestd),
    {ok, _} = application:ensure_all_started(inets),
    Tests = [feature_flags_config, feature_flags_disabled,
             pg_presence_pubsub, dist_routing_authority,
             supervision_restart_strategies, hot_upgrade_live,
             cache_ets_dets, telemetry_observer_metrics,
             gen_statem_gates_deep, backpressure_shed,
             circuit_breaker, ratelimit_token_bucket, tracing_spans,
             alarms_deep, ws_hibernating_deep, deploy_rollback_deep,
             drain_rebalance_deep, diagnose_deep, backup_deep,
             container_pause_commit_fake, json_unicode_escape],
    Results = [begin io:format("test ~p ... ",[T]),
        try ?MODULE:T(), io:format("ok~n"), ok
        catch C:R:St -> io:format("FAIL ~p:~p ~p~n",[C,R,St]), fail end
        end || T <- Tests],
    application:stop(nestd),
    case lists:member(fail,Results) of
        true -> {error,failures};
        false -> io:format("all ~p v6 tests passed~n",[length(Tests)]), ok end.

tmp(Name) ->
    "/tmp/nestd-v6-" ++ Name ++ "-" ++ os:getpid() ++ "-" ++
    integer_to_list(erlang:unique_integer([positive])).

feature_flags_config() ->
    Path = tmp("cfg") ++ ".yml",
    ok = file:write_file(Path,
        "http_port: 8787\nfeatures:\n  pg: off\n  cache: on\n"
        "features.breaker: off\n"),
    Cfg = nestd_config:load(Path),
    ?assertEqual("off", maps:get("features.pg", Cfg)),
    ?assertEqual("on", maps:get("features.cache", Cfg)),
    ?assertEqual("off", maps:get("features.breaker", Cfg)),
    ?assertEqual(ok, nestd_config:validate(Cfg)),
    FromCfg = nestd_features:from_config(Cfg),
    ?assertEqual(false, maps:get(pg, FromCfg)),
    ?assertEqual(true, maps:get(cache, FromCfg)),
    ?assertEqual(11, length(nestd_features:known())),
    [?assertEqual(true, nestd_features:enabled(F))
     || F <- nestd_features:known()].

feature_flags_disabled() ->
    [begin
         ok = nestd_features:set(F, false),
         ?assertEqual({error, {feature_disabled, F}},
                      nestd_features:check(F)),
         ok = nestd_features:set(F, true),
         ?assertEqual(ok, nestd_features:check(F))
     end || F <- nestd_features:known()],
    %% Disabled API = typed error, not a crash / fake success.
    ok = nestd_features:set(cache, false),
    ?assertEqual({error, {feature_disabled, cache}}, nestd_cache:get(k)),
    ok = nestd_features:set(cache, true),
    ok = nestd_features:set(pg, false),
    ?assertEqual({error, {feature_disabled, pg}}, nestd_pg:join(t1)),
    ok = nestd_features:set(pg, true),
    ok = nestd_features:set(container, false),
    ?assertEqual({error, {feature_disabled, container}},
                 nestd_container:start("flagbox", #{backend => fake})),
    ok = nestd_features:set(container, true),
    ok = nestd_features:set(telemetry, false),
    {ok, {{_, 503, _}, _, Body}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/metrics"),
    ?assert(binary:match(iolist_to_binary(Body),
                         <<"feature_disabled">>) =/= nomatch),
    ok = nestd_features:set(telemetry, true),
    %% Env var wins over app env.
    os:putenv("NESTD_FEATURE_BREAKER", "off"),
    ?assertEqual(false, nestd_features:enabled(breaker)),
    os:unsetenv("NESTD_FEATURE_BREAKER"),
    ?assertEqual(true, nestd_features:enabled(breaker)).

pg_presence_pubsub() ->
    Topic = {v6, erlang:unique_integer([positive])},
    ok = nestd_pg:join(Topic),
    {ok, Members} = nestd_pg:members(Topic),
    ?assert(lists:member(self(), Members)),
    {ok, Nodes, Count} = nestd_pg:presence(Topic),
    ?assertEqual([node()], Nodes),
    ?assert(Count >= 1),
    {ok, N} = nestd_pg:broadcast(Topic, hello_pg),
    ?assert(N >= 1),
    receive {nestd_pg, Topic, hello_pg} -> ok
    after 2000 -> error(pg_timeout) end,
    ok = nestd_pg:leave(Topic).

dist_routing_authority() ->
    ?assertEqual(bucket_cas, nestd_dist:authority()),
    {ok, Nodes} = nestd_dist:nodes(),
    ?assert(lists:member(node(), Nodes)),
    ?assertEqual({ok, pong}, nestd_dist:ping(node())),
    {local, {ok, State}} = nestd_dist:route_cell("agent", "dist1",
                                                 <<"hi">>, #{}),
    ?assert(maps:get(count, State) >= 1),
    {local, {ok, _}} = nestd_dist:route_cell(
                         "agent", "dist1", <<"hi2">>,
                         #{owner_node => node()}),
    ?assertMatch({error, {route_failed, _, _}},
                 nestd_dist:route_cell("agent", "dist1", <<"x">>,
                                       #{owner_node => 'nope@127.0.0.1'})).

supervision_restart_strategies() ->
    application:set_env(nestd, cell_supervision,
                        #{"supclass" => #{restart => transient,
                                          strategy => one_for_one,
                                          intensity => 5, period => 10}}),
    Cfg = nestd_cell_sup:config_for("supclass"),
    ?assertEqual(transient, maps:get(restart, Cfg)),
    Spec = nestd_cell_sup:child_spec("supclass", "s1", Cfg),
    ?assertEqual(transient, maps:get(restart, Spec)),
    {ok, Sup} = nestd_cell_sup:start_link("supclass", "s1"),
    [{_, Pid1, worker, _}] = supervisor:which_children(Sup),
    {ok, _} = nestd_cell:message(Pid1, <<"before">>),
    exit(Pid1, kill),
    timer:sleep(300),
    [{_, Pid2, worker, _}] = supervisor:which_children(Sup),
    ?assert(is_pid(Pid2) andalso Pid2 =/= Pid1),
    {ok, State} = nestd_cell:get_state(Pid2),
    ?assert(maps:get(count, State) >= 1),
    unlink(Sup), exit(Sup, shutdown), timer:sleep(100),
    %% temporary: no restart
    {ok, Sup2} = nestd_cell_sup:start_link(
                   "supclass", "s2", #{restart => temporary,
                                       strategy => one_for_all,
                                       intensity => 5, period => 10}),
    [{_, Pid3, worker, _}] = supervisor:which_children(Sup2),
    exit(Pid3, kill),
    timer:sleep(300),
    Children = supervisor:which_children(Sup2),
    ?assertEqual([], [P || {_, P, _, _} <- Children, is_pid(P)]),
    unlink(Sup2), exit(Sup2, shutdown),
    application:unset_env(nestd, cell_supervision).

hot_upgrade_live() ->
    %% code_change on a live resident cell
    {ok, Pid} = nestd_cell:start_link("agent", "hot1"),
    {ok, _} = nestd_cell:message(Pid, <<"x">>),
    ok = nestd_hot_upgrade:upgrade_cell(Pid, []),
    {resident, Data} = sys:get_state(Pid),
    ?assertEqual(2, maps:get(version, Data)),
    {ok, State} = nestd_cell:get_state(Pid),
    ?assert(maps:get(count, State) >= 1),
    nestd_cell:shed(Pid), timer:sleep(100),
    %% load new beam over old, purge old code
    Src = tmp("probe") ++ ".erl",
    Mod = nestd_hot_probe,
    ok = file:write_file(Src, "-module(nestd_hot_probe).\n"
                              "-export([v/0]).\nv() -> 1.\n"),
    {ok, Mod, Beam1} = compile:file(Src, [binary, return_errors]),
    {ok, Mod} = nestd_hot_upgrade:load_module(Mod, Beam1),
    ?assertEqual(1, Mod:v()),
    ok = file:write_file(Src, "-module(nestd_hot_probe).\n"
                              "-export([v/0]).\nv() -> 2.\n"),
    {ok, Mod, Beam2} = compile:file(Src, [binary, return_errors]),
    {ok, Mod} = nestd_hot_upgrade:load_module(Mod, Beam2),
    ?assertEqual(2, Mod:v()),
    ?assertEqual(true, nestd_hot_upgrade:check_old(Mod)),
    {ok, _} = nestd_hot_upgrade:purge(Mod),
    ?assertEqual(false, nestd_hot_upgrade:check_old(Mod)),
    code:purge(Mod), code:delete(Mod).

cache_ets_dets() ->
    ok = nestd_cache:clear(),
    ok = nestd_cache:put(k1, v1, 60000),
    ?assertEqual({ok, v1}, nestd_cache:get(k1)),
    ok = nestd_cache:put(short, gone, 50),
    timer:sleep(120),
    ?assertEqual(not_found, nestd_cache:get(short)),
    {ok, Stats} = nestd_cache:stats(),
    ?assert(maps:get(ets_size, Stats) >= 1),
    %% dets mirror: restart cache process, entry survives
    ok = supervisor:terminate_child(nestd_sup, nestd_cache),
    {ok, _} = supervisor:restart_child(nestd_sup, nestd_cache),
    ?assertEqual({ok, v1}, nestd_cache:get(k1)),
    ok = nestd_cache:delete(k1),
    ?assertEqual(not_found, nestd_cache:get(k1)).

telemetry_observer_metrics() ->
    Info = nestd_telemetry:observer_info(),
    ?assert(maps:get(process_count, Info) > 0),
    ?assert(maps:get(memory_total, Info) > 0),
    ?assert(is_map(maps:get(features, Info))),
    {ok, {{_, 200, _}, _, Body}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/metrics"),
    Bin = iolist_to_binary(Body),
    ?assert(binary:match(Bin, <<"observer">>) =/= nomatch),
    ?assert(binary:match(Bin, <<"process_count">>) =/= nomatch),
    {ok, {{_, 200, _}, _, Health}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/health"),
    ?assert(binary:match(iolist_to_binary(Health), <<"1.4.0">>) =/= nomatch).

gen_statem_gates_deep() ->
    {ok, Pid} = nestd_cell:start_link("agent", "gate1"),
    %% unknown events do not crash the state machine
    Pid ! nonsense,
    gen_statem:cast(Pid, nonsense),
    {ok, S1} = nestd_cell:message(Pid, <<"a">>),
    {ok, S2} = nestd_cell:message(Pid, <<"b">>),
    ?assertEqual(maps:get(count, S1) + 1, maps:get(count, S2)),
    ?assertEqual([<<"a">>, <<"b">>],
                 lists:nthtail(length(maps:get(messages, S2)) - 2,
                               maps:get(messages, S2))),
    Act1 = maps:get(activations, S2),
    nestd_cell:shed(Pid), timer:sleep(150),
    ?assert(not is_process_alive(Pid)),
    {ok, Pid2} = nestd_cell:start_link("agent", "gate1"),
    {ok, S3} = nestd_cell:get_state(Pid2),
    ?assertEqual(Act1 + 1, maps:get(activations, S3)),
    ?assertEqual(maps:get(count, S2), maps:get(count, S3)),
    nestd_cell:shed(Pid2), timer:sleep(100),
    %% idle state_timeout sheds resident cell
    application:set_env(nestd, idle_ms, 100),
    {ok, Pid3} = nestd_cell:start_link("agent", "gate-idle"),
    timer:sleep(400),
    ?assert(not is_process_alive(Pid3)),
    application:set_env(nestd, idle_ms, 60000).

backpressure_shed() ->
    Key = {v6, erlang:unique_integer([positive])},
    ok = nestd_backpressure:set_limit(Key, 2),
    ok = nestd_backpressure:acquire(Key, 2),
    ok = nestd_backpressure:acquire(Key, 2),
    ?assertEqual({ok, 2}, nestd_backpressure:in_flight(Key)),
    ?assertMatch({error, {shed, Key, 2, 2}},
                 nestd_backpressure:acquire(Key, 2)),
    ?assertMatch({error, {shed, _, _, _}},
                 nestd_backpressure:run(Key, 2, fun() -> ran end)),
    ok = nestd_backpressure:release(Key),
    ?assertEqual(ran, nestd_backpressure:run(Key, 2, fun() -> ran end)),
    ok = nestd_backpressure:release(Key),
    ?assertEqual({ok, 0}, nestd_backpressure:in_flight(Key)).

circuit_breaker() ->
    Key = {v6, erlang:unique_integer([positive])},
    Opts = #{threshold => 2, cooldown_ms => 200},
    ?assertEqual({error, boom},
                 nestd_breaker:call(Key, fun() -> {error, boom} end, Opts)),
    ?assertEqual({ok, closed, 1}, nestd_breaker:state(Key)),
    ?assertEqual({error, boom},
                 nestd_breaker:call(Key, fun() -> {error, boom} end, Opts)),
    ?assertEqual({ok, open, 2}, nestd_breaker:state(Key)),
    ?assertEqual({error, {circuit_open, Key}},
                 nestd_breaker:call(Key, fun() -> ok end, Opts)),
    timer:sleep(300),
    ?assertEqual(ok, nestd_breaker:call(Key, fun() -> ok end, Opts)),
    ?assertEqual({ok, closed, 0}, nestd_breaker:state(Key)),
    %% crash counts as failure
    ?assertMatch({error, {crashed, error, _}},
                 nestd_breaker:call(Key, fun() -> error(x) end, Opts)),
    ok = nestd_breaker:reset(Key).

ratelimit_token_bucket() ->
    Key = {v6, erlang:unique_integer([positive])},
    ok = nestd_ratelimit:allow(Key, 2, 100),
    ok = nestd_ratelimit:allow(Key, 2, 100),
    ?assertEqual({error, {rate_limited, Key}},
                 nestd_ratelimit:allow(Key, 2, 100)),
    timer:sleep(50),
    ok = nestd_ratelimit:allow(Key, 2, 100),
    {ok, Tokens} = nestd_ratelimit:tokens(Key, 2, 100),
    ?assert(Tokens >= 0.0 andalso Tokens =< 2.0).

tracing_spans() ->
    ok = nestd_trace:clear(),
    Result = nestd_trace:span(<<"outer">>, fun(Outer) ->
        nestd_trace:span(<<"inner">>, maps:get(span_id, Outer),
                         fun(_Inner) -> inner_done end),
        outer_done
    end),
    ?assertEqual(outer_done, Result),
    {ok, Spans} = nestd_trace:export(),
    ?assertEqual(2, length(Spans)),
    Names = lists:sort([maps:get(name, S) || S <- Spans]),
    ?assertEqual([<<"inner">>, <<"outer">>], Names),
    [Inner] = [S || S <- Spans, maps:get(name, S) =:= <<"inner">>],
    [Outer] = [S || S <- Spans, maps:get(name, S) =:= <<"outer">>],
    ?assertEqual(maps:get(span_id, Outer), maps:get(parent_id, Inner)),
    ?assert(maps:get(duration_us, Outer) >= 0),
    ?assertEqual(16, byte_size(maps:get(span_id, Outer))).

alarms_deep() ->
    {ok, _} = nestd_router:send("agent", "alarm1", <<"seed">>),
    ok = nestd_router:set_alarm("agent", "alarm1", 100),
    timer:sleep(400),
    {ok, State} = nestd_router:get_state("agent", "alarm1"),
    ?assert(lists:member(<<"alarm">>, maps:get(messages, State))),
    %% waker hint fires once through fleet claim shape
    At = erlang:system_time(millisecond) + 50,
    ok = nestd_waker:set_hint("agent", "alarm2", At, <<"wake">>),
    timer:sleep(600),
    {ok, State2} = nestd_router:get_state("agent", "alarm2"),
    ?assert(maps:get(count, State2) >= 1).

ws_hibernating_deep() ->
    {ok, Sock} = gen_tcp:connect("127.0.0.1", nestd_ws:port(),
                                 [binary, {active, false}, {packet, raw}]),
    Key = base64:encode(<<1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16>>),
    Req = <<"GET /ws/agent/wsdeep HTTP/1.1\r\nHost: localhost\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            "Sec-WebSocket-Key: ", Key/binary, "\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n">>,
    ok = gen_tcp:send(Sock, Req),
    {ok, Resp} = gen_tcp:recv(Sock, 0, 5000),
    ?assert(binary:match(Resp, <<"101">>) =/= nomatch),
    timer:sleep(150),
    %% hibernating: socket parked, cell not resident
    ?assert(not lists:member({"agent", "wsdeep"},
                             nestd_router:list_resident())),
    ok = gen_tcp:send(Sock, masked_frame(<<"wake-please">>)),
    {ok, Frame} = gen_tcp:recv(Sock, 0, 5000),
    {ok, 1, Payload, _} = nestd_ws:decode_frame(Frame),
    ?assert(binary:match(Payload, <<"wake-please">>) =/= nomatch),
    %% second message on same parked socket also wakes
    timer:sleep(150),
    ok = gen_tcp:send(Sock, masked_frame(<<"again">>)),
    {ok, Frame2} = gen_tcp:recv(Sock, 0, 5000),
    {ok, 1, Payload2, _} = nestd_ws:decode_frame(Frame2),
    ?assert(binary:match(Payload2, <<"again">>) =/= nomatch),
    gen_tcp:close(Sock).

masked_frame(Payload) ->
    Mask = <<1, 2, 3, 4>>,
    Masked = << <<(B bxor binary:at(Mask, I rem 4))>>
                || {I, B} <- lists:enumerate(0, binary_to_list(Payload)) >>,
    <<16#81, (16#80 bor byte_size(Payload)), Mask/binary, Masked/binary>>.

deploy_rollback_deep() ->
    Dir = tmp("deploy"),
    ok = filelib:ensure_dir(filename:join(Dir, "keep")),
    ok = file:write_file(filename:join(Dir, "nestd.yml"),
                         "http_port: 8787\n"),
    ok = file:write_file(filename:join(Dir, "app.txt"), <<"v1">>),
    {ok, G1} = nestd_deploy:deploy(Dir),
    ok = file:write_file(filename:join(Dir, "app.txt"), <<"v2">>),
    {ok, G2} = nestd_deploy:deploy(Dir),
    ?assertEqual(G1 + 1, G2),
    ?assertEqual(G2, nestd_deploy:current_generation()),
    %% failed deploy keeps current generation
    ?assertEqual({error, invalid_bundle},
                 nestd_deploy:deploy(tmp("missing"))),
    ?assertEqual(G2, nestd_deploy:current_generation()),
    ?assertEqual({ok, G1}, nestd_deploy:rollback()),
    ?assertEqual(G1, nestd_deploy:current_generation()),
    {ok, Bundle} = nestd_deploy:fetch_bundle(G2),
    ?assert(byte_size(Bundle) > 0).

drain_rebalance_deep() ->
    Now = erlang:system_time(millisecond),
    ?assertMatch({move, "a", _}, nestd_pressure:rebalance(
        [{"a", 900, 1000, 1, Now}, {"b", 100, 1000, 1, Now}])),
    %% deadband: near-equal moves nothing
    ?assertEqual(none, nestd_pressure:rebalance(
        [{"a", 510, 1000, 1, Now}, {"b", 500, 1000, 1, Now}])),
    %% stale samples move nothing
    ?assertEqual(none, nestd_pressure:rebalance(
        [{"a", 900, 1000, 1, Now - 60000}, {"b", 100, 1000, 1, Now}])),
    %% mixed generations move nothing
    ?assertEqual(none, nestd_pressure:rebalance(
        [{"a", 900, 1000, 1, Now}, {"b", 100, 1000, 2, Now}])),
    ok = nestd_pressure:set_drain("node1"),
    {ok, Token} = nestd_pressure:drain_token(),
    ?assertEqual("node1", maps:get(node, Token)),
    ?assertEqual(not_ready, nestd_pressure:readiness("node1", "node1", false)),
    ?assertEqual(ready, nestd_pressure:readiness("node1", "node1", true)),
    ?assertEqual(ready, nestd_pressure:readiness("node2", "node1", false)),
    {Latch, shed_hard} = nestd_pressure:latch(nestd_pressure:new_latch(), 0.99),
    {_Latch2, none} = nestd_pressure:latch(Latch, 0.10).

diagnose_deep() ->
    %% local CAS probe (diagnose core)
    Key = "probe/v6-" ++ integer_to_list(erlang:unique_integer([positive])),
    {ok, 1} = nestd_store:put_cas(Key, a, none),
    ?assertMatch({error, _}, nestd_store:put_cas(Key, b, none)),
    %% docker diagnose: typed unavailable on absent socket
    ?assertMatch({error, {docker_unavailable, _}},
                 nestd_docker:ping(#{socket => "/tmp/no-docker-v6.sock"})),
    ?assertEqual(false, nestd_docker:available(
                          #{socket => "/tmp/no-docker-v6.sock"})),
    %% bucket diagnose against unreachable endpoint: typed, no crash
    Cfg = #{endpoint => "http://127.0.0.1:1", bucket => "b",
            access => "a", secret => "s", region => "us-east-1"},
    ?assertMatch({error, _, _}, nestd_bucket_store:diagnose(Cfg)),
    ?assert(is_map(nestd_features:all())).

backup_deep() ->
    {ok, _} = nestd_router:send("agent", "backup1", <<"keepme">>),
    Out = tmp("backup") ++ ".snap",
    {ok, Info} = nestd_backup:backup(Out),
    ?assert(maps:get(files, Info) > 0),
    Target = tmp("restore"),
    {ok, Restored} = nestd_backup:restore(Out, Target),
    ?assertEqual(maps:get(files, Info), maps:get(files, Restored)),
    %% corrupt backup rejected typed
    Bad = tmp("bad") ++ ".snap",
    ok = file:write_file(Bad, <<"not a snapshot">>),
    ?assertMatch({error, _}, nestd_backup:restore(Bad, tmp("badrestore"))).

container_pause_commit_fake() ->
    Name = "v6box" ++ integer_to_list(erlang:unique_integer([positive])),
    {ok, Name} = nestd_container:start(Name, #{backend => fake,
                                               class => Name}),
    {ok, _} = nestd_container:exec(Name, "echo state-42 > s.txt"),
    {ok, Image} = nestd_container:snapshot(Name),
    {ok, _} = nestd_container:exec(Name, "echo changed > s.txt"),
    ok = nestd_container:wake(Name, #{from_snapshot => true}),
    ?assertEqual({ok, <<"state-42\n">>},
                 nestd_container:file_get(Name, "s.txt")),
    {ok, Status} = nestd_container:status(Name),
    ?assertEqual(Image, maps:get(snapshot_image, Status)),
    ok = nestd_container:destroy(Name).

json_unicode_escape() ->
    %% Go daemons emit \u003e etc in inspect Args
    ?assertEqual(#{<<"a">> => <<">&<">>},
                 nestd_json:decode(<<"{\"a\":\"\\u003e\\u0026\\u003c\"}">>)),
    ?assertEqual(#{<<"e">> => <<240,159,152,128>>},
                 nestd_json:decode(<<"{\"e\":\"\\ud83d\\ude00\"}">>)).
