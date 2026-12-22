-module(nestd_v3_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
run() ->
    Dir = "/tmp/nestd-v3-test-" ++ os:getpid() ++ "-" ++ integer_to_list(erlang:system_time(microsecond)),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    Tests = [objects_api, egress_gate, limits_budget, env_secrets, log_tail, dev_watch],
    Results = [begin io:format("test ~p ... ",[T]),
        try ?MODULE:T(), io:format("ok~n"), ok
        catch C:R:St -> io:format("FAIL ~p:~p ~p~n",[C,R,St]), fail end
        end || T <- Tests],
    case lists:member(fail,Results) of
        true -> {error,failures};
        false -> io:format("all ~p v3 tests passed~n",[length(Tests)]), ok end.
objects_api() ->
    ok = nestd_objects:put("b1","a/b.txt",<<"hello">>,#{type=><<"text">>}),
    ?assertEqual({ok,<<"hello">>}, nestd_objects:get("b1","a/b.txt")),
    {ok,M} = nestd_objects:head("b1","a/b.txt"),
    ?assertEqual(5, maps:get(size,M)),
    ?assertEqual(["a/b.txt"], nestd_objects:list("b1")),
    ok = nestd_objects:delete("b1","a/b.txt"),
    ?assertEqual(not_found, nestd_objects:get("b1","a/b.txt")).
egress_gate() ->
    Allow = nestd_egress:parse_allowlist("pypi.org:443, crates.io"),
    ?assertEqual(ok, nestd_egress:allowed("pypi.org",443,Allow)),
    ?assertEqual({error,not_allowlisted}, nestd_egress:allowed("evil.example",443,Allow)),
    ?assertEqual({error,private_range_denied}, nestd_egress:allowed("169.254.169.254",80,[{"169.254.169.254",80}])),
    ?assertEqual({error,private_range_denied}, nestd_egress:allowed("172.16.0.1",443,[{"172.16.0.1",443}])),
    ?assertEqual({error,not_allowlisted}, nestd_egress:fetch("https://evil.example/",Allow)).
limits_budget() ->
    ?assertEqual(ok, nestd_limits:check_heap(self(), 100000000)),
    {error,{heap_exceeded,_,1}} = nestd_limits:check_heap(self(),1),
    B0 = nestd_limits:new_budget(3),
    {ok,B1} = nestd_limits:spend_turn(B0,2),
    ?assertEqual(1, nestd_limits:remaining(B1)),
    ?assertEqual({error,turn_limit_exceeded}, nestd_limits:spend_turn(B1,2)).
env_secrets() ->
    os:putenv("NESTD_TEST_SECRET","s3cr3t-value"),
    ?assertEqual("key=s3cr3t-value", nestd_env:expand("key=${NESTD_TEST_SECRET}")),
    ?assertEqual({ok,"s3cr3t-value"}, nestd_env:get_secret("NESTD_TEST_SECRET")),
    ?assertEqual("s3***ue", nestd_env:redact("s3cr3t-value")).
log_tail() ->
    ok = nestd_log:append("agent","a1","first"),
    ok = nestd_log:append("agent","a1","second"),
    Lines = nestd_log:tail("agent","a1",1),
    ?assertEqual(1,length(Lines)),
    ?assert(binary:match(hd(Lines),<<"second">>) =/= nomatch).
dev_watch() ->
    F = "/tmp/nestd-watch-" ++ os:getpid() ++ ".txt",
    ok = file:write_file(F,<<"1">>),
    W = nestd_dev:watch([F],self()),
    timer:sleep(300),
    ok = file:write_file(F,<<"22">>),
    receive {changed,_} -> ok after 3000 -> error(no_change_event) end,
    nestd_dev:stop(W).
