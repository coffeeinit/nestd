%% v1.2.0 engine: group commit, SQL batch, auth default, fuzz.
-module(nestd_v9_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).

run() ->
    Dir = "/tmp/nestd-v9-test-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    application:set_env(nestd, http_port, 0, [{persistent,true}]),
    application:set_env(nestd, ws_port, 0, [{persistent,true}]),
    application:unset_env(nestd, operator_secret),
    application:set_env(nestd, data_auth, true, [{persistent,true}]),
    _ = application:stop(nestd),
    timer:sleep(200),
    {ok, _} = application:ensure_all_started(nestd),
    {ok, _} = application:ensure_all_started(inets),
    Tests = [group_commit, sql_batch, auth_default, data_auth, fuzz_inputs,
             egress_deny, version_120],
    [begin io:format("v9 ~p~n", [T]), ok = ?MODULE:T() end || T <- Tests],
    io:format("v9: ~p tests pass~n", [length(Tests)]), ok.

group_commit() ->
    {ok, Gate} = nestd_gate:start_link(),
    Counter = counters:new(1, []),
    Opts = #{proof => fun() -> counters:add(Counter, 1, 1),
                               timer:sleep(5), ok end,
             epoch => 7,
             ownership => fun() -> {ok, 7} end},
    Parent = self(),
    [spawn(fun() ->
               {ok, Ref} = nestd_gate:submit_group(
                             Gate, {cell, a, 7}, I, Opts, 10),
               receive {gate_released, Ref, I} -> Parent ! {ok, I}
               after 5000 -> Parent ! {timeout, I} end
           end) || I <- lists:seq(1, 50)],
    Rs = [receive {ok, _} = R -> R; {timeout, _} = R -> R after 10000 -> timeout end
          || _ <- lists:seq(1, 50)],
    ?assertEqual(50, length([1 || {ok, _} <- Rs])),
    %% 50 replies, ONE proof (group commit), stats agree
    ?assertEqual(1, counters:get(Counter, 1)),
    Stats = nestd_gate:group_stats(Gate),
    ?assertEqual(1, maps:get(proofs, Stats)),
    ?assertEqual(50, maps:get(replies, Stats)),
    %% stale epoch batch never releases
    Bad = Opts#{ownership := fun() -> {ok, 8} end},
    {ok, Ref2} = nestd_gate:submit_group(Gate, {cell, b, 7}, never, Bad, 1),
    receive {gate_failed, Ref2, {stale_epoch, 7, 8}} -> ok
    after 5000 -> error(stale_batch_released) end,
    ok = nestd_gate:stop(Gate), ok.

sql_batch() ->
    Db = "v9db",
    ok = nestd_sql:create_table(Db, "t"),
    ok = nestd_sql:create_index(Db, "t", id, #{unique => true}),
    Rows = [#{id => I} || I <- lists:seq(1, 500)],
    {ok, 500} = nestd_sql:insert_batch(Db, "t", Rows),
    {ok, All} = nestd_sql:select(Db, "t"),
    ?assertEqual(500, length(All)),
    {ok, [#{id := 250}]} = nestd_sql:select(Db, "t", #{id => 250}),
    %% unique violation in batch: nothing appended
    {error, {unique_violation, id}} =
        nestd_sql:insert_batch(Db, "t", [#{id => 501}, #{id => 1}]),
    {ok, All2} = nestd_sql:select(Db, "t"),
    ?assertEqual(500, length(All2)),
    %% tx rollback still clean
    {error, {rollback, _}} = nestd_sql:transaction(Db, fun() ->
        {ok, _} = nestd_sql:insert(Db, "t", #{id => 999}),
        {rollback, nope} end),
    {ok, All3} = nestd_sql:select(Db, "t"),
    ?assertEqual(500, length(All3)),
    ?assertEqual(4, nestd_sqlite:pool_size()),
    ok.

auth_default() ->
    ?assert(nestd_auth:auth_required()),
    Secret = nestd_auth:secret(),
    ?assert(is_binary(Secret) andalso byte_size(Secret) >= 32),
    ?assertEqual(Secret, nestd_auth:secret()),
    {ok, Info} = file:read_file_info(nestd_auth:secret_file()),
    ?assertEqual(8#600, element(8, Info) band 8#777),
    %% unsigned operator request rejected, signed accepted
    Body = nestd_json:encode(#{args => [<<"version">>]}),
    {ok, {{_, 401, _}, _, _}} = httpc:request(
        post, {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/operator/cli", [],
               "application/json", Body}, [], []),
    Ts = erlang:system_time(second), Nonce = <<"v9-nonce-1">>,
    Sig = nestd_auth:sign(Secret, <<"POST">>, <<"/operator/cli">>,
                          Body, Ts, Nonce, nestd_auth:audience()),
    Hdrs = [{"x-nestd-ts", integer_to_list(Ts)},
            {"x-nestd-nonce", binary_to_list(Nonce)},
            {"x-nestd-signature", binary_to_list(Sig)}],
    {ok, {{_, 200, _}, _, Resp}} = httpc:request(
        post, {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/operator/cli", Hdrs,
               "application/json", Body}, [], []),
    ?assert(binary:match(list_to_binary(Resp), <<"nestd 1.4.0">>) =/= nomatch),
    %% replay rejected
    {ok, {{_, 401, _}, _, _}} = httpc:request(
        post, {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/operator/cli", Hdrs,
               "application/json", Body}, [], []),
    ok.

data_auth() ->
    Secret = nestd_auth:secret(),
    Bearer = [{"Authorization", "Bearer " ++ binary_to_list(Secret)}],
    %% unauthenticated data routes rejected (cell/queue/pubsub/rpc/sql/kv/metrics)
    Unauth = [{"POST", "/cell/agent/x/message", "{\"message\":\"hi\"}"},
              {"GET", "/cell/agent/x/state", ""},
              {"POST", "/queue/q/push", "{\"message\":\"hi\"}"},
              {"POST", "/pubsub/t/publish", "{\"message\":\"hi\"}"},
              {"POST", "/rpc/b/i", "{\"message\":\"hi\"}"},
              {"GET", "/sql/db/t", ""},
              {"GET", "/kv/ns/k", ""},
              {"GET", "/metrics", ""},
              {"GET", "/fleet/owner/agent/x", ""},
              {"GET", "/deploy/current", ""}],
    [begin
         Req = case M of
                   "GET" -> {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "" ++ Path, []};
                   _ -> {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "" ++ Path, [],
                         "application/json", B}
               end,
         {ok, {{_, 401, _}, _, _}} =
             httpc:request(list_to_atom(string:lowercase(M)), Req, [], [])
     end || {M, Path, B} <- Unauth],
    %% bearer accepted, wrong bearer rejected, health open
    {ok, {{_, 200, _}, _, _}} = httpc:request(post,
        {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/cell/agent/x/message", Bearer,
         "application/json", "{\"message\":\"hi\"}"}, [], []),
    {ok, {{_, 401, _}, _, _}} = httpc:request(post,
        {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/cell/agent/x/message",
         [{"Authorization", "Bearer wrong"}],
         "application/json", "{\"message\":\"hi\"}"}, [], []),
    {ok, {{_, 200, _}, _, _}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/health"),
    ok.

fuzz_inputs() ->
    rand:seed(exsplus, {1, 2, 3}),
    %% WS frame decoder: random bytes never crash, huge len rejected
    [case (catch nestd_ws:decode_frame(
                   crypto:strong_rand_bytes(rand:uniform(64)))) of
         incomplete -> ok;
         {ok, _, _, _} -> ok;
         {error, frame_too_large} -> ok;
         Other -> error({ws_fuzz, Other})
     end || _ <- lists:seq(1, 2000)],
    Huge = <<16#82, 16#ff, (1 bsl 40):64, 1, 2, 3, 4>>,
    ?assertEqual({error, frame_too_large}, nestd_ws:decode_frame(Huge)),
    %% JSON decoder random bytes: value or crash-caught, never hang
    [catch nestd_json:decode(crypto:strong_rand_bytes(rand:uniform(128)))
     || _ <- lists:seq(1, 1000)],
    %% HTTP garbage: daemon survives, health still ok after
    [begin
         {ok, S} = gen_tcp:connect("127.0.0.1", nestd_http:port(),
                                   [binary, {active, false}]),
         gen_tcp:send(S, crypto:strong_rand_bytes(256)),
         gen_tcp:close(S)
     end || _ <- lists:seq(1, 50)],
    timer:sleep(300),
    {ok, {{_, 200, _}, _, _}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/health"),
    %% auth verify garbage headers typed error, no crash
    {error, _} = nestd_auth:verify(<<"s">>, <<"POST">>, <<"/x">>, <<>>,
        #{<<"x-nestd-ts">> => <<"notanumber">>,
          <<"x-nestd-nonce">> => <<"n">>,
          <<"x-nestd-signature">> => <<"00">>},
        erlang:system_time(second)),
    ok.

egress_deny() ->
    Allow = nestd_egress:parse_allowlist("example.com:443,api.test:8443"),
    ok = nestd_egress:allowed("example.com", 443, Allow),
    {error, not_allowlisted} = nestd_egress:allowed("example.com", 80, Allow),
    {error, not_allowlisted} = nestd_egress:allowed("evil.com", 443, Allow),
    [?assertEqual({error, private_range_denied},
                  nestd_egress:allowed(H, 443, Allow))
     || H <- ["127.0.0.1", "10.0.0.5", "192.168.1.1", "172.16.0.1",
              "169.254.169.254", "localhost", "::1", "fe80::1",
              "metadata.google.internal", "foo.local", "db.internal"]],
    %% even allowlisting a private host cannot open it
    Allow2 = nestd_egress:parse_allowlist("127.0.0.1:443"),
    {error, private_range_denied} =
        nestd_egress:allowed("127.0.0.1", 443, Allow2),
    ok.

version_120() ->
    ?assertEqual({ok, "nestd 1.4.0"}, nestd_cli:dispatch(version)), ok.
