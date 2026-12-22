%% v1.2.0 bug-fix regressions: Jana bug list 1-14, one test each.
-module(nestd_v10_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertNot(X), (fun() -> case (X) of false -> ok; Other -> error({assertNot, ?LINE, Other}) end end)()).
-define(assertMatch(Pat, Expr), (fun() -> case (Expr) of Pat -> ok; Other -> error({assertMatch, ?LINE, Other}) end end)()).

run() ->
    Dir = "/tmp/nestd-v10-test-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    application:set_env(nestd, http_port, 0, [{persistent,true}]),
    application:set_env(nestd, ws_port, 0, [{persistent,true}]),
    application:set_env(nestd, data_auth, true, [{persistent,true}]),
    os:putenv("NESTD_OPERATOR_SECRET", "v10-secret-0123456789"),
    _ = application:stop(nestd), timer:sleep(200),
    {ok, _} = application:ensure_all_started(nestd),
    {ok, _} = application:ensure_all_started(inets),
    Tests = [b01_operator_no_auth, b02_env_secret_loaded,
             b03_data_auth_bind, b04_store_wildcard_delete,
             b05_ws_token_origin, b06_invalid_json,
             b07_queue_ack_nack_http, b08_history_cap_page,
             b09_rate_backpressure_breaker, b10_dot_keys,
             b11_query_strip, b12_content_length,
             b13_unknown_cell_404, b14_limits],
    [begin io:format("v10 ~p~n", [T]), ok = ?MODULE:T() end || T <- Tests],
    os:unsetenv("NESTD_OPERATOR_SECRET"),
    io:format("v10: ~p tests pass~n", [length(Tests)]), ok.

bearer() -> [{"Authorization", "Bearer v10-secret-0123456789"}].
req(Method, Path, Hdrs, Body) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "" ++ Path,
    R = case Method of
            get -> {Url, Hdrs};
            _ -> {Url, Hdrs, "application/json", Body} end,
    {ok, {{_, Code, _}, _, Resp}} = httpc:request(Method, R, [], []),
    {Code, Resp}.
raw(Payload) ->
    {ok, S} = gen_tcp:connect("127.0.0.1", nestd_http:port(), [binary, {active, false}]),
    ok = gen_tcp:send(S, Payload),
    Resp = case gen_tcp:recv(S, 0, 3000) of
               {ok, D} -> D; _ -> <<>> end,
    gen_tcp:close(S), Resp.

b01_operator_no_auth() ->
    {401, _} = req(post, "/operator/cli", [], "{\"args\":[\"version\"]}"),
    {401, _} = req(get, "/operator/status", [], ""),
    ok.
b02_env_secret_loaded() ->
    ?assertEqual(<<"v10-secret-0123456789">>, nestd_auth:secret()),
    {200, _} = req(post, "/cell/agent/b02/message", bearer(),
                   "{\"message\":\"hi\"}"), ok.
b03_data_auth_bind() ->
    {401, _} = req(post, "/cell/agent/b03/message", [],
                   "{\"message\":\"hi\"}"),
    ?assertEqual({127,0,0,1}, nestd_http:bind_ip()), ok.
b04_store_wildcard_delete() ->
    Key = "cells/agent/a*b?c/state",
    {ok, _} = nestd_store:put(Key, #{count => 1}),
    {ok, _, #{count := 1}} = nestd_store:get(Key),
    ?assert(lists:member(Key, nestd_store:list("cells/agent"))),
    ok = nestd_store:delete(Key),
    ?assertEqual(not_found, nestd_store:get(Key)),
    ?assertNot(lists:member(Key, nestd_store:list("cells/agent"))), ok.
b05_ws_token_origin() ->
    Handshake = fun(Path, Extra) ->
        {ok, S} = gen_tcp:connect("127.0.0.1", nestd_ws:port(), [binary, {active, false}]),
        Key = base64:encode(crypto:strong_rand_bytes(16)),
        ok = gen_tcp:send(S, ["GET ", Path, " HTTP/1.1\r\nHost: 127.0.0.1:" ++ integer_to_list(nestd_ws:port()) ++ "\r\n",
            "Upgrade: websocket\r\nConnection: Upgrade\r\n",
            "Sec-WebSocket-Key: ", Key, "\r\n", Extra, "\r\n"]),
        R = case gen_tcp:recv(S, 0, 3000) of {ok, D} -> D; _ -> <<>> end,
        gen_tcp:close(S), R end,
    NoTok = Handshake("/ws/agent/b05", ""),
    ?assertEqual(nomatch, binary:match(NoTok, <<"101">>)),
    BadOrigin = Handshake("/ws/agent/b05?token=v10-secret-0123456789",
                          "Origin: http://evil.example\r\n"),
    ?assertEqual(nomatch, binary:match(BadOrigin, <<"101">>)),
    Good = Handshake("/ws/agent/b05?token=v10-secret-0123456789",
                     "Origin: http://127.0.0.1:" ++ integer_to_list(nestd_ws:port()) ++ "\r\n"),
    ?assert(binary:match(Good, <<"101">>) =/= nomatch), ok.
b06_invalid_json() ->
    {400, _} = req(post, "/cell/agent/b06/message", bearer(), "not-json"),
    {400, _} = req(post, "/sql/db/t", bearer(), "{bad"),
    {200, _} = req(get, "/health", [], ""), ok.
b07_queue_ack_nack_http() ->
    {200, Push} = req(post, "/queue/b07/push", bearer(),
                      "{\"message\":\"job\"}"),
    #{<<"id">> := Id} = nestd_json:decode(list_to_binary(Push)),
    {200, Pull1} = req(post, "/queue/b07/pull", bearer(), "{}"),
    #{<<"delivery_token">> := Tok1} =
        nestd_json:decode(list_to_binary(Pull1)),
    AckBody = fun(T) -> "{\"id\":" ++ integer_to_list(Id) ++
                        ",\"delivery_token\":\"" ++
                        binary_to_list(T) ++ "\"}" end,
    {200, _} = req(post, "/queue/b07/nack", bearer(), AckBody(Tok1)),
    {200, Pull2} = req(post, "/queue/b07/pull", bearer(), "{}"),
    #{<<"delivery_token">> := Tok2} =
        nestd_json:decode(list_to_binary(Pull2)),
    {200, _} = req(post, "/queue/b07/ack", bearer(), AckBody(Tok2)),
    {200, Empty} = req(post, "/queue/b07/pull", bearer(), "{}"),
    ?assert(binary:match(list_to_binary(Empty), <<"empty">>) =/= nomatch), ok.
b08_history_cap_page() ->
    application:set_env(nestd, cell_history_cap, 10),
    [{ok, _} = nestd_router:send("agent", "b08", integer_to_binary(I))
     || I <- lists:seq(1, 25)],
    {ok, State} = nestd_router:get_state("agent", "b08"),
    ?assertEqual(10, length(maps:get(messages, State))),
    ?assertEqual(25, maps:get(count, State)),
    {200, Page} = req(get, "/cell/agent/b08/state?offset=8&limit=2",
                      bearer(), ""),
    #{<<"messages">> := Msgs, <<"total">> := 10} =
        nestd_json:decode(list_to_binary(Page)),
    ?assertEqual(2, length(Msgs)),
    application:set_env(nestd, cell_history_cap, 1000), ok.
b09_rate_backpressure_breaker() ->
    _ = nestd_breaker:reset(b09key),
    [{error, _} = nestd_breaker:call(b09key, fun() -> {error, x} end)
     || _ <- lists:seq(1, 3)],
    ?assertMatch({error, {circuit_open, _}},
                 nestd_breaker:call(b09key, fun() -> ok end)),
    _ = nestd_breaker:reset(b09key),
    ok = nestd_backpressure:acquire(b09bp, 1),
    ?assertMatch({error, {shed, _, _, _}},
                 nestd_backpressure:acquire(b09bp, 1)),
    ok = nestd_backpressure:release(b09bp),
    application:set_env(nestd, http_rate_per_sec, 1),
    Codes = [element(1, req(get, "/cell/agent/b09/state", bearer(), ""))
             || _ <- lists:seq(1, 6)],
    application:set_env(nestd, http_rate_per_sec, 1000),
    ?assert(lists:member(429, Codes)), ok.
b10_dot_keys() ->
    R1 = raw(<<"GET /kv/ns/.. HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer v10-secret-0123456789\r\n\r\n">>),
    ?assert(binary:match(R1, <<"400">>) =/= nomatch),
    R2 = raw(<<"GET /kv/ns/%2e%2e HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer v10-secret-0123456789\r\n\r\n">>),
    ?assert(binary:match(R2, <<"400">>) =/= nomatch),
    R3 = raw(<<"POST /cell/%2e/x/message HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer v10-secret-0123456789\r\nContent-Length: 2\r\n\r\n{}">>),
    ?assert(binary:match(R3, <<"400">>) =/= nomatch), ok.
b11_query_strip() ->
    {200, _} = req(post, "/cell/agent/b11/message?src=test", bearer(),
                   "{\"message\":\"hi\"}"),
    {200, _} = req(get, "/cell/agent/b11/state?offset=0&limit=5",
                   bearer(), ""),
    {200, _} = req(get, "/health?x=1", [], ""),
    {200, _} = req(get, "/metrics?x=1", bearer(), ""), ok.
b12_content_length() ->
    Bad = raw(<<"POST /cell/agent/b12/message HTTP/1.1\r\nHost: x\r\n"
                "Authorization: Bearer v10-secret-0123456789\r\n"
                "Content-Length: abc\r\n\r\n{}">>),
    ?assert(binary:match(Bad, <<"400">>) =/= nomatch),
    Dup = raw(<<"POST /cell/agent/b12/message HTTP/1.1\r\nHost: x\r\n"
                "Authorization: Bearer v10-secret-0123456789\r\n"
                "Content-Length: 2\r\nContent-Length: 2\r\n\r\n{}">>),
    ?assert(binary:match(Dup, <<"400">>) =/= nomatch),
    Neg = raw(<<"POST /cell/agent/b12/message HTTP/1.1\r\nHost: x\r\n"
                "Authorization: Bearer v10-secret-0123456789\r\n"
                "Content-Length: -1\r\n\r\n">>),
    ?assert(binary:match(Neg, <<"400">>) =/= nomatch), ok.
b13_unknown_cell_404() ->
    {404, _} = req(get, "/cell/agent/never-existed-b13/state",
                   bearer(), ""),
    ?assertNot(lists:member({"agent", "never-existed-b13"},
                            nestd_router:list_resident())), ok.
b14_limits() ->
    Many = iolist_to_binary(
        ["GET /health HTTP/1.1\r\nHost: x\r\n",
         [["X-H", integer_to_list(I), ": v\r\n"] || I <- lists:seq(1, 150)],
         "\r\n"]),
    ?assert(binary:match(raw(Many), <<"400">>) =/= nomatch),
    Big = iolist_to_binary(
        ["GET /health HTTP/1.1\r\nHost: x\r\nX-Big: ",
         binary:copy(<<"a">>, 9000), "\r\n\r\n"]),
    ?assert(binary:match(raw(Big), <<"400">>) =/= nomatch),
    {200, _} = req(get, "/health", [], ""), ok.
