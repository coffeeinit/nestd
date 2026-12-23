%% v1.0 final closure: gaps found in last upstream audit + issues map.
-module(nestd_v7_tests).
-compile(export_all).
-compile({no_auto_import,[get/1]}).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).

run() ->
    Dir = "/tmp/nestd-v7-test-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    application:set_env(nestd, http_port, 0, [{persistent,true}]),
    application:set_env(nestd, data_auth, false, [{persistent,true}]),
    application:set_env(nestd, ws_port, 0, [{persistent,true}]),
    application:set_env(nestd, max_body_bytes, 64, [{persistent,true}]),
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
    Tests = [health_alias_node, body_limit_413, cell_delete_gc,
             deploy_list_prune, cli_final, version_final],
    [begin io:format("v7 ~p~n", [T]), ok = ?MODULE:T() end || T <- Tests],
    application:unset_env(nestd, max_body_bytes),
    io:format("v7: ~p tests pass~n", [length(Tests)]), ok.

get(Path) ->
    {ok, {{_, Code, _}, _, Body}} =
        httpc:request(get, {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "" ++ Path, []}, [], []),
    {Code, list_to_binary(Body)}.

health_alias_node() ->
    {200, B} = get("/.well-known/nestd/health"),
    ?assert(binary:match(B, <<"1.4.0">>) =/= nomatch),
    ?assert(binary:match(B, <<"node">>) =/= nomatch), ok.

body_limit_413() ->
    Big = lists:duplicate(200, $x),
    {ok, {{_, Code, _}, _, _}} = httpc:request(post,
        {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/cell/a/b/message", [],
         "application/json", Big}, [], []),
    ?assertEqual(413, Code), ok.

cell_delete_gc() ->
    {ok, _} = nestd_router:send("agent", "gone", <<"hi">>),
    {ok, _} = nestd_store:put("cells/agent/gone/epoch-1/state", old),
    {ok, Keys} = nestd_router:gc_dry_run(),
    ?assert(length(Keys) >= 1),
    {ok, N} = nestd_router:delete_cell("agent", "gone"),
    ?assert(N >= 1),
    ?assertEqual([], nestd_store:list("cells/agent/gone")), ok.

deploy_list_prune() ->
    [ok = nestd_store:put_binary(
        "deploy/gen-" ++ integer_to_list(G) ++ ".tar", <<"x">>)
     || G <- [1,2,3]],
    {ok, _} = nestd_store:put("deploy/current",
        #{generation => 3, previous => 2, sha256 => <<>>, at_ms => 0}),
    ?assertEqual([1,2,3], nestd_deploy:list_generations()),
    {ok, Deleted} = nestd_deploy:prune(1),
    ?assertEqual([1], Deleted),
    ?assertEqual([2,3], nestd_deploy:list_generations()), ok.

cli_final() ->
    ?assertEqual({ok, version}, nestd_cli:parse(["version"])),
    ?assertEqual({ok, deploy_list}, nestd_cli:parse(["deploy","list"])),
    ?assertEqual({ok, {deploy_prune, 2}},
                 nestd_cli:parse(["deploy","prune","2"])),
    ?assertEqual({ok, cell_gc_dry_run},
                 nestd_cli:parse(["cell","gc","--dry-run"])), ok.

version_final() ->
    ?assertEqual({ok, "nestd 1.4.0"}, nestd_cli:dispatch(version)), ok.
