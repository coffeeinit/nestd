%% SEP-C: larger fresh-process suites. Each run_* assumes a fresh
%% Erlang process (the runner starts one per function) and builds
%% its own store dir, ports, tokens and OS/app env from scratch,
%% restoring the environment and deleting the store on exit.
%%   run_http/0            auth/RBAC/HMAC, TLS, bad JSON/query/
%%                         limits, 500 concurrent real-socket reqs
%%   run_deploy_backup/0   generations/rollback/prune, backup/
%%                         restore drill, corrupt backups
%%   run_container/0       fake backend at scale, lifecycle,
%%                         file confinement, egress deny
%%   run_fleet/0           CAS 500 claimants, epoch takeover,
%%                         partition + self-fence
%%   run_config_secrets/0  strict config/env matrix, secret
%%                         put/get/rotate/migrate/corrupt
-module(nestd_sep_c_tests).
-export([run_http/0, run_deploy_backup/0, run_container/0,
         run_fleet/0, run_config_secrets/0]).

-define(assertEqual(E, A),
        (fun() -> bump(),
                  case (A) =:= (E) of
                      true -> ok;
                      false -> error({assertEqual, ?LINE, E, A})
                  end end)()).
-define(assert(X),
        (fun() -> bump(),
                  case (X) of
                      true -> ok;
                      Other -> error({assert, ?LINE, Other})
                  end end)()).
-define(assertMatch(Pat, Expr),
        (fun() -> bump(),
                  case (Expr) of
                      Pat -> ok;
                      Other -> error({assertMatch, ?LINE, Other})
                  end end)()).

-define(DATA, "sep-c-data-token-0123456789abcdef").
-define(OPER, "sep-c-operator-token-0123456789ab").
-define(ADMIN, "sep-c-admin-token-0123456789abcdef").
-define(SECRET, "sep-c-operator-secret-0123456789").

bump() -> put(sep_c_asserts, get(sep_c_asserts) + 1), ok.

%% ------------------------------------------------------------------
%% Fresh environment scaffolding
%% ------------------------------------------------------------------

app_env_keys() ->
    [store_dir, http_port, ws_port, tls_port, tls_cert_file,
     tls_key_file, node_id, data_auth, idle_ms, lease_ttl_ms,
     max_body_bytes, max_connections, http_rate_per_sec,
     http_max_inflight, http_deadline_ms, operator_secret,
     data_token, operator_token, admin_token, secret_store_key,
     peer_secret, control_secret, assets_dir, docker_socket,
     podman_socket, container_image, container_backend,
     container_operator_opts, cell_state_backend, rpc_bindings,
     features, queue_sync, control_enabled, kv_origin,
     store_backend, bucket_cfg, cell_history_cap, peer_port,
     sqlite_pool_size, control_rotation_grace_ms].

setup(Name) ->
    put(sep_c_asserts, 0),
    Root = "/tmp/nestd-sep-c-" ++ Name ++ "-" ++ os:getpid() ++
           "-" ++ integer_to_list(
                    erlang:unique_integer([positive, monotonic])),
    Store = filename:join(Root, "store"),
    ok = filelib:ensure_dir(filename:join(Store, "keep")),
    SavedOs = [{K, os:getenv(K)} || K <- os_env_names()],
    [os:unsetenv(K) || {K, _} <- SavedOs],
    _ = application:stop(nestd),
    timer:sleep(50),
    _ = application:load(nestd),
    SavedApp = [{K, application:get_env(nestd, K)}
                || K <- app_env_keys()],
    [application:unset_env(nestd, K) || K <- app_env_keys()],
    EmptyCfg = filename:join(Root, "empty.yml"),
    ok = file:write_file(EmptyCfg, <<"# sep-c fresh config\n">>),
    os:putenv("NESTD_CONFIG", EmptyCfg),
    application:set_env(nestd, store_dir, Store, [{persistent, true}]),
    application:set_env(nestd, node_id, "sep-c-node",
                        [{persistent, true}]),
    application:set_env(nestd, data_auth, true, [{persistent, true}]),
    application:set_env(nestd, idle_ms, 600000, [{persistent, true}]),
    application:set_env(nestd, lease_ttl_ms, 10000,
                        [{persistent, true}]),
    #{root => Root, store => Store, saved_os => SavedOs,
      saved_app => SavedApp}.

%% Every NESTD_* / SEP_C_* variable currently set, so a fresh run
%% cannot inherit tokens, ports or feature flags from the shell.
os_env_names() ->
    Names = [hd(string:split(E, "=")) || E <- os:getenv()],
    [N || N <- Names,
          lists:prefix("NESTD_", N) orelse
          lists:prefix("SEP_C_", N)] ++
    ["NESTD_CONFIG", "NESTD_ALLOW_FAKE", "NESTD_SECRET_KEY"].

cleanup(Ctx) ->
    _ = application:stop(nestd),
    timer:sleep(50),
    [os:unsetenv(K) || K <- os_env_names()],
    [case V of
         false -> os:unsetenv(K);
         _ -> os:putenv(K, V)
     end || {K, V} <- maps:get(saved_os, Ctx)],
    [application:unset_env(nestd, K) || K <- app_env_keys()],
    [case V of
         undefined -> ok;
         {ok, Val} ->
             application:set_env(nestd, K, Val, [{persistent, true}])
     end || {K, V} <- maps:get(saved_app, Ctx)],
    _ = file:del_dir_r(maps:get(root, Ctx)),
    ok.

with_ctx(Name, Fun) ->
    Ctx = setup(Name),
    try Fun(Ctx) of
        ok ->
            io:format("sep_c ~s: ok (~p assertions)~n",
                      [Name, get(sep_c_asserts)]),
            ok
    after
        cleanup(Ctx)
    end.

set_tokens() ->
    os:putenv("NESTD_OPERATOR_SECRET", ?SECRET),
    os:putenv("NESTD_DATA_TOKEN", ?DATA),
    os:putenv("NESTD_OPERATOR_TOKEN", ?OPER),
    os:putenv("NESTD_ADMIN_TOKEN", ?ADMIN),
    ok.

free_port() ->
    {ok, L} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(L),
    ok = gen_tcp:close(L),
    Port.

start_app() ->
    Http = free_port(),
    Ws = free_port(),
    application:set_env(nestd, http_port, Http, [{persistent, true}]),
    application:set_env(nestd, ws_port, Ws, [{persistent, true}]),
    application:set_env(nestd, http_rate_per_sec, 100000,
                        [{persistent, true}]),
    application:set_env(nestd, http_max_inflight, 4000,
                        [{persistent, true}]),
    application:set_env(nestd, max_connections, 4000,
                        [{persistent, true}]),
    application:set_env(nestd, max_body_bytes, 4096,
                        [{persistent, true}]),
    {ok, _} = application:ensure_all_started(nestd),
    {Http, Ws}.

%% Barrier-synchronised parallel map: every worker waits for `go`
%% so contention is real, results come back in worker order.
parallel(N, Fun) -> parallel(N, Fun, 90000).
parallel(N, Fun, Timeout) ->
    Self = self(),
    Workers = [spawn_monitor(
                 fun() ->
                     receive go -> ok end,
                     Self ! {sep_done, self(), (catch Fun(I))}
                 end) || I <- lists:seq(1, N)],
    [Pid ! go || {Pid, _} <- Workers],
    [receive
         {sep_done, Pid, R} ->
             receive {'DOWN', Ref, process, Pid, _} -> ok
                     after 5000 -> ok end,
             R;
         {'DOWN', Ref, process, Pid, Reason} ->
             {worker_died, Reason}
     after Timeout -> error({parallel_timeout, Pid})
     end || {Pid, Ref} <- Workers].

count(Value, List) -> length([1 || V <- List, V =:= Value]).

write_file(Path, Content) ->
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Path, Content),
    Path.

%% ------------------------------------------------------------------
%% Raw HTTP / HTTPS over real sockets
%% ------------------------------------------------------------------

bearer(Token) -> <<"Authorization: Bearer ", Token/binary, "\r\n">>.
bearer_l(Token) -> bearer(list_to_binary(Token)).

http_req(Port, Method, Path, Headers, Body) ->
    Payload = iolist_to_binary(
                [Method, " ", Path, " HTTP/1.1\r\nHost: 127.0.0.1\r\n",
                 Headers,
                 "Content-Type: application/json\r\n"
                 "Content-Length: ", integer_to_binary(byte_size(Body)),
                 "\r\nConnection: close\r\n\r\n", Body]),
    http_raw(Port, Payload).

http_raw(Port, Payload) ->
    case gen_tcp:connect("127.0.0.1", Port,
                         [binary, {active, false}], 10000) of
        {ok, Sock} ->
            _ = gen_tcp:send(Sock, Payload),
            Resp = recv_tcp(Sock, <<>>),
            gen_tcp:close(Sock),
            parse_resp(Resp);
        {error, Reason} -> {connect_error, Reason, <<>>}
    end.

recv_tcp(Sock, Acc) ->
    case gen_tcp:recv(Sock, 0, 10000) of
        {ok, Data} -> recv_tcp(Sock, <<Acc/binary, Data/binary>>);
        _ -> Acc
    end.

parse_resp(<<>>) -> {empty, <<>>, <<>>};
parse_resp(Resp) ->
    case binary:split(Resp, <<"\r\n\r\n">>) of
        [Head, Body] ->
            case binary:split(Head, <<" ">>, [global]) of
                [<<"HTTP/1.1">>, Code | _] ->
                    {binary_to_integer(Code), Body, Resp};
                _ -> {garbage, Body, Resp}
            end;
        _ -> {garbage, <<>>, Resp}
    end.

code_of({Code, _Body, _Raw}) -> Code.

hmac_headers(Secret, Method, Path, Body, Nonce) ->
    hmac_headers(Secret, Method, Path, Body, Nonce,
                 erlang:system_time(second)).
hmac_headers(Secret, Method, Path, Body, Nonce, Ts) ->
    Sig = nestd_auth:sign(Secret, Method, Path, Body, Ts, Nonce,
                          nestd_auth:audience()),
    iolist_to_binary(
      ["x-nestd-ts: ", integer_to_binary(Ts), "\r\n",
       "x-nestd-nonce: ", Nonce, "\r\n",
       "x-nestd-signature: ", Sig, "\r\n"]).

https_req(Port, Method, Path, Headers, Body) ->
    https_req(Port, Method, Path, Headers, Body,
              [{verify, verify_none}]).
https_req(Port, Method, Path, Headers, Body, SslOpts) ->
    Payload = iolist_to_binary(
                [Method, " ", Path, " HTTP/1.1\r\nHost: localhost\r\n",
                 Headers,
                 "Content-Type: application/json\r\n"
                 "Content-Length: ", integer_to_binary(byte_size(Body)),
                 "\r\nConnection: close\r\n\r\n", Body]),
    https_raw(Port, Payload, SslOpts).

https_raw(Port, Payload) -> https_raw(Port, Payload, [{verify, verify_none}]).
https_raw(Port, Payload, SslOpts) ->
    {ok, _} = application:ensure_all_started(ssl),
    case ssl:connect("127.0.0.1", Port,
                     [binary, {active, false}] ++ SslOpts, 10000) of
        {ok, Sock} ->
            _ = ssl:send(Sock, Payload),
            Resp = recv_ssl(Sock, <<>>),
            ssl:close(Sock),
            parse_resp(Resp);
        {error, Reason} -> {connect_error, Reason, <<>>}
    end.

recv_ssl(Sock, Acc) ->
    case ssl:recv(Sock, 0, 10000) of
        {ok, Data} -> recv_ssl(Sock, <<Acc/binary, Data/binary>>);
        _ -> Acc
    end.

%% ------------------------------------------------------------------
%% run_http
%% ------------------------------------------------------------------

run_http() ->
    with_ctx("http", fun(Ctx) ->
        set_tokens(),
        {Port, _Ws} = start_app(),
        http_auth_rbac(Port),
        http_hmac(Port),
        http_bad_json_query(Port),
        http_limits(Port),
        http_concurrent_500(Port),
        http_tls(Ctx, Port),
        http_auth_toggles(Port),
        ok
    end).

http_auth_rbac(Port) ->
    Data = bearer_l(?DATA), Oper = bearer_l(?OPER),
    Admin = bearer_l(?ADMIN), Wrong = bearer(<<"wrong-token-0123456789">>),
    SecretB = bearer_l(?SECRET),
    %% Health is open; everything else needs a credential.
    ?assertEqual(200, code_of(http_req(Port, "GET", "/health",
                                       <<>>, <<>>))),
    ?assertEqual(200, code_of(http_req(Port, "GET",
                                       "/.well-known/nestd/health",
                                       <<>>, <<>>))),
    %% RBAC matrix: {Method, Path, Body, [none,wrong,data,oper,admin]}
    Matrix =
        [{"GET", "/metrics", <<>>, [401, 401, 403, 200, 200]},
         {"GET", "/deploy/current", <<>>, [401, 401, 403, 200, 200]},
         {"GET", "/fleet/owner/agent/nope", <<>>,
          [401, 401, 403, 404, 404]},
         {"GET", "/operator/status", <<>>, [401, 401, 403, 200, 200]},
         {"PUT", "/kv/sep/rbac", <<"{\"value\":\"v\"}">>,
          [401, 401, 200, 200, 200]},
         {"GET", "/kv/sep/rbac", <<>>, [401, 401, 200, 200, 200]},
         {"POST", "/cell/agent/rbac/message",
          <<"{\"message\":\"hi\"}">>, [401, 401, 200, 200, 200]},
         {"GET", "/cell/agent/rbac/state", <<>>,
          [401, 401, 200, 200, 200]},
         {"POST", "/queue/sep-rbac/push", <<"{\"message\":\"j\"}">>,
          [401, 401, 200, 200, 200]},
         {"POST", "/operator/cli", <<"{\"args\":[\"version\"]}">>,
          [401, 401, 403, 200, 200]},
         {"POST", "/operator/cli",
          <<"{\"args\":[\"deploy\",\"rollback\"]}">>,
          [401, 401, 403, 403, 200]},
         {"POST", "/operator/cli",
          <<"{\"args\":[\"cell\",\"delete\",\"agent\",\"rbac\"]}">>,
          [401, 401, 403, 403, 200]},
         {"POST", "/operator/cli",
          <<"{\"args\":[\"backup\",\"/tmp/sep-c-rbac.snap\"]}">>,
          [401, 401, 403, 403, 200]},
         {"DELETE", "/kv/sep/rbac", <<>>, [401, 401, 200, 200, 200]}],
    Creds = [<<>>, Wrong, Data, Oper, Admin],
    [begin
         Got = [code_of(http_req(Port, M, P, C, B)) || C <- Creds],
         ?assertEqual({M, P, Expected}, {M, P, Got})
     end || {M, P, B, Expected} <- Matrix],
    file:delete("/tmp/sep-c-rbac.snap"),
    %% 403 body names the required role; 401 body is generic (no
    %% oracle for which credential check failed).
    {403, Forbidden, _} = http_req(Port, "GET", "/metrics", Data, <<>>),
    ?assert(binary:match(Forbidden, <<"\"required_role\":\"operator\"">>)
            =/= nomatch),
    {401, Unauth, _} = http_req(Port, "GET", "/metrics", Wrong, <<>>),
    ?assertEqual(#{<<"error">> => <<"unauthorized">>},
                 nestd_json:decode(Unauth)),
    %% Operator secret as Bearer never works on data routes while a
    %% data token is configured (credential separation).
    ?assertEqual(401, code_of(http_req(Port, "GET", "/kv/sep/rbac",
                                       SecretB, <<>>))),
    ?assertEqual(401, code_of(http_req(Port, "GET", "/operator/status",
                                       SecretB, <<>>))),
    %% Role is reported on operator status.
    {200, Status, _} = http_req(Port, "GET", "/operator/status",
                                Oper, <<>>),
    ?assert(binary:match(Status, <<"\"role\":\"operator\"">>) =/= nomatch),
    %% Malformed Authorization schemes are 401, never a crash/200.
    [?assertEqual(401, code_of(http_req(
                        Port, "GET", "/kv/sep/rbac", H, <<>>)))
     || H <- [<<"Authorization: Basic ", ?DATA, "\r\n">>,
              <<"Authorization: Bearer\r\n">>,
              <<"Authorization: Bearer \r\n">>,
              <<"Authorization: bearer ", ?DATA, "\r\n">>,
              <<"Authorization: Bearer", ?DATA, "\r\n">>,
              <<"Authorization: Bearer ", ?DATA, " extra\r\n">>]],
    ok.

http_hmac(Port) ->
    Body = <<"{\"message\":\"signed\"}">>,
    Path = <<"/cell/agent/hmac/message">>,
    Sign = fun(Secret, Nonce) ->
               hmac_headers(Secret, <<"POST">>, Path, Body, Nonce)
           end,
    %% Each role credential can sign data routes; legacy operator
    %% secret cannot (data token configured).
    [?assertEqual(200, code_of(http_req(Port, "POST", Path,
                                        Sign(S, N), Body)))
     || {S, N} <- [{<<?DATA>>, <<"sep-h1">>},
                   {<<?OPER>>, <<"sep-h2">>},
                   {<<?ADMIN>>, <<"sep-h3">>}]],
    ?assertEqual(401, code_of(http_req(Port, "POST", Path,
                                       Sign(<<?SECRET>>, <<"sep-h4">>),
                                       Body))),
    %% Replay: same nonce+signature a second time is refused.
    Replay = Sign(<<?DATA>>, <<"sep-replay">>),
    ?assertEqual(200, code_of(http_req(Port, "POST", Path, Replay, Body))),
    ?assertEqual(401, code_of(http_req(Port, "POST", Path, Replay, Body))),
    %% Nonce is global across credentials: a data-signed nonce
    %% cannot be re-spent by an operator-signed request.
    ?assertEqual(401, code_of(http_req(
                        Port, "POST", Path,
                        Sign(<<?OPER>>, <<"sep-replay">>), Body))),
    %% Stale / future timestamps, tampered body/path/method,
    %% wrong secret, missing pieces: all generic 401.
    Now = erlang:system_time(second),
    [?assertEqual(401, code_of(http_req(Port, "POST", P, H, B)))
     || {P, H, B} <-
            [{Path, hmac_headers(<<?DATA>>, <<"POST">>, Path, Body,
                                 <<"sep-stale">>, Now - 3600), Body},
             {Path, hmac_headers(<<?DATA>>, <<"POST">>, Path, Body,
                                 <<"sep-future">>, Now + 3600), Body},
             {Path, Sign(<<?DATA>>, <<"sep-tamper-body">>),
              <<"{\"message\":\"evil\"}">>},
             {<<"/cell/agent/other/message">>,
              Sign(<<?DATA>>, <<"sep-tamper-path">>), Body},
             {Path, hmac_headers(<<?DATA>>, <<"GET">>, Path, Body,
                                 <<"sep-tamper-method">>), Body},
             {Path, Sign(<<"attacker-secret-0123456789">>,
                         <<"sep-wrong-secret">>), Body},
             {Path, <<"x-nestd-ts: ", (integer_to_binary(Now))/binary,
                      "\r\nx-nestd-nonce: sep-no-sig\r\n">>, Body},
             {Path, <<"x-nestd-nonce: sep-no-ts\r\n"
                      "x-nestd-signature: abc\r\n">>, Body},
             {Path, <<"x-nestd-ts: notanumber\r\n"
                      "x-nestd-nonce: sep-bad-ts\r\n"
                      "x-nestd-signature: abc\r\n">>, Body}]],
    %% Legacy operator-secret HMAC is admin on operator routes;
    %% data-token HMAC there is a valid credential below role: 403.
    CliBody = <<"{\"args\":[\"version\"]}">>,
    CliPath = <<"/operator/cli">>,
    ?assertEqual(200, code_of(http_req(
                        Port, "POST", CliPath,
                        hmac_headers(<<?SECRET>>, <<"POST">>, CliPath,
                                     CliBody, <<"sep-legacy">>),
                        CliBody))),
    ?assertEqual(403, code_of(http_req(
                        Port, "POST", CliPath,
                        hmac_headers(<<?DATA>>, <<"POST">>, CliPath,
                                     CliBody, <<"sep-data-cli">>),
                        CliBody))),
    ok.

http_bad_json_query(Port) ->
    Data = bearer_l(?DATA),
    BadBodies = [<<>>, <<"{">>, <<"{\"message\":}">>, <<"[1,2]">>,
                 <<"\"str\"">>, <<"42">>, <<"null">>, <<"true">>,
                 <<"{\"message\":\"x\",\"message\":\"y\"}">>,
                 <<"{\"message\":\"x\"} trailing">>,
                 iolist_to_binary([lists:duplicate(200, "["),
                                   lists:duplicate(200, "]")]),
                 <<"{'message':'x'}">>, <<255, 254, 123>>],
    [?assertEqual(400, code_of(http_req(
                        Port, "POST", "/cell/agent/badjson/message",
                        Data, B)))
     || B <- BadBodies],
    [?assertEqual(400, code_of(http_req(Port, "PUT", "/kv/sep/bad",
                                        Data, B)))
     || B <- BadBodies],
    %% KV PUT without a value field is a client error, not a
    %% silent empty-string write.
    ?assertEqual(400, code_of(http_req(Port, "PUT", "/kv/sep/novalue",
                                       Data, <<"{}">>))),
    ?assertEqual(404, code_of(http_req(Port, "GET", "/kv/sep/novalue",
                                       Data, <<>>))),
    %% Operator CLI arg shapes.
    Oper = bearer_l(?OPER),
    [?assertEqual(400, code_of(http_req(Port, "POST", "/operator/cli",
                                        Oper, B)))
     || B <- [<<"{}">>, <<"{\"args\":[]}">>, <<"{\"args\":\"version\"}">>,
              <<"{\"args\":[123]}">>, <<"{\"args\":[null]}">>,
              <<"{bad">>]],
    %% Query paging: seed 12 messages, then valid + invalid pages.
    [begin
         {200, _, _} = http_req(
                         Port, "POST", "/cell/agent/paged/message", Data,
                         iolist_to_binary(
                           ["{\"message\":\"m", integer_to_binary(I),
                            "\"}"]))
     end || I <- lists:seq(1, 12)],
    Page = fun(Q) ->
               {Code, Body, _} = http_req(
                                   Port, "GET",
                                   "/cell/agent/paged/state" ++ Q,
                                   Data, <<>>),
               {Code, case Code of
                          200 -> nestd_json:decode(Body);
                          _ -> Body
                      end}
           end,
    {200, P1} = Page("?offset=0&limit=5"),
    ?assertEqual(5, length(maps:get(<<"messages">>, P1))),
    ?assertEqual(12, maps:get(<<"total">>, P1)),
    {200, P2} = Page("?offset=10&limit=5"),
    ?assertEqual(2, length(maps:get(<<"messages">>, P2))),
    {200, P3} = Page("?offset=999&limit=5"),
    ?assertEqual([], maps:get(<<"messages">>, P3)),
    {200, P4} = Page(""),
    ?assertEqual(12, length(maps:get(<<"messages">>, P4))),
    %% Invalid paging values are 400, never silently defaulted.
    [?assertEqual(400, element(1, Page(Q)))
     || Q <- ["?offset=-1", "?offset=abc", "?offset=1.5",
              "?offset=", "?offset=01", "?offset=+1",
              "?limit=0", "?limit=-5", "?limit=abc", "?limit=",
              "?limit=1001", "?limit=999999999999999999999",
              "?offset=1&offset=2", "?limit=1&limit=2",
              "?offset=999999999999999999999"]],
    %% Unknown query keys are ignored (proxies add their own).
    ?assertEqual(200, element(1, Page("?utm_source=x&limit=2"))),
    ok.

http_limits(Port) ->
    Data = bearer_l(?DATA),
    %% max_body_bytes = 4096 (start_app): at-limit ok, over 413.
    Pad = fun(N) ->
              iolist_to_binary(
                ["{\"value\":\"", binary:copy(<<"x">>, N), "\"}"])
          end,
    AtLimit = Pad(4096 - byte_size(<<"{\"value\":\"\"}">>)),
    ?assertEqual(4096, byte_size(AtLimit)),
    ?assertEqual(200, code_of(http_req(Port, "PUT", "/kv/sep/big",
                                       Data, AtLimit))),
    ?assertEqual(413, code_of(http_req(Port, "PUT", "/kv/sep/big",
                                       Data, Pad(5000)))),
    %% Declared-huge Content-Length is refused before body arrives.
    ?assertEqual(413, code_of(http_raw(
                        Port,
                        <<"PUT /kv/sep/big HTTP/1.1\r\nHost: x\r\n",
                          Data/binary,
                          "Content-Length: 999999999\r\n\r\n">>))),
    %% Request grammar corpus.
    Cases =
        [{400, <<"GET /health HTTP/9.9\r\nHost: x\r\n\r\n">>},
         {400, <<"GET http://evil.example/health HTTP/1.1\r\n"
                 "Host: x\r\n\r\n">>},
         {400, <<"GET * HTTP/1.1\r\nHost: x\r\n\r\n">>},
         {400, <<"G@T /health HTTP/1.1\r\nHost: x\r\n\r\n">>},
         {400, <<"GET /health HTTP/1.1\r\nHost: x\r\nHost: y\r\n\r\n">>},
         {400, <<"GET /health HTTP/1.1\r\nHost: x\r\n folded\r\n\r\n">>},
         {400, <<"GET /health HTTP/1.1\r\nHost: x\r\nBadLine\r\n\r\n">>},
         {400, iolist_to_binary(
                 ["POST /kv/sep/x HTTP/1.1\r\nHost: x\r\n", Data,
                  "Transfer-Encoding: chunked\r\n"
                  "Content-Length: 2\r\n\r\n{}"])},
         {400, iolist_to_binary(
                 ["PUT /kv/sep/x HTTP/1.1\r\nHost: x\r\n", Data,
                  "Content-Length: 2\r\nContent-Length: 2\r\n\r\n{}"])},
         {400, iolist_to_binary(
                 ["PUT /kv/sep/x HTTP/1.1\r\nHost: x\r\n", Data,
                  "Content-Length: -1\r\n\r\n"])},
         {400, iolist_to_binary(
                 ["PUT /kv/sep/x HTTP/1.1\r\nHost: x\r\n", Data,
                  "Content-Length: 02\r\n\r\n{}"])},
         {400, iolist_to_binary(
                 ["GET /", binary:copy(<<"a">>, 9000),
                  " HTTP/1.1\r\nHost: x\r\n\r\n"])},
         {400, iolist_to_binary(
                 ["GET /health HTTP/1.1\r\nHost: x\r\nX-Big: ",
                  binary:copy(<<"a">>, 9000), "\r\n\r\n"])},
         {400, iolist_to_binary(
                 ["GET /health HTTP/1.1\r\nHost: x\r\n",
                  [["X-H", integer_to_binary(I), ": v\r\n"]
                   || I <- lists:seq(1, 150)], "\r\n"])},
         {400, iolist_to_binary(
                 ["GET /kv/sep/%2e%2e HTTP/1.1\r\nHost: x\r\n",
                  Data, "\r\n"])},
         {400, iolist_to_binary(
                 ["GET /kv/sep/a%2fb HTTP/1.1\r\nHost: x\r\n",
                  Data, "\r\n"])},
         {404, iolist_to_binary(
                 ["GET /nope HTTP/1.1\r\nHost: x\r\n", Data, "\r\n"])},
         {404, iolist_to_binary(
                 ["PATCH /kv/sep/x HTTP/1.1\r\nHost: x\r\n", Data,
                  "Content-Length: 2\r\n\r\n{}"])},
         {200, <<"GET /health HTTP/1.0\r\n\r\n">>}],
    [?assertEqual(Expected, code_of(http_raw(Port, Payload)))
     || {Expected, Payload} <- Cases],
    %% Slow-loris: partial head/body dies at the deadline, daemon
    %% stays healthy and the listener process is untouched.
    HttpPid = whereis(nestd_http),
    application:set_env(nestd, http_deadline_ms, 400),
    try
        [begin
             T0 = erlang:monotonic_time(millisecond),
             {Code, _, _} = http_raw(Port, Payload),
             ?assertEqual(empty, Code),
             ?assert(erlang:monotonic_time(millisecond) - T0 < 3000)
         end || Payload <- [<<"GET /health HTTP/1.1\r\nHost: x">>,
                            <<"GET /health HTTP/1.1\nHost: x\n\n">>,
                            iolist_to_binary(
                              ["PUT /kv/sep/slow HTTP/1.1\r\n"
                               "Host: x\r\n", Data,
                               "Content-Length: 100\r\n\r\n{}"])]]
    after
        application:unset_env(nestd, http_deadline_ms)
    end,
    ?assertEqual(HttpPid, whereis(nestd_http)),
    %% In-flight shed: limit 0 sheds data routes (503), health open.
    application:set_env(nestd, http_max_inflight, 0),
    try
        ?assertEqual(503, code_of(http_req(Port, "GET", "/kv/sep/big",
                                           Data, <<>>))),
        ?assertEqual(200, code_of(http_req(Port, "GET", "/health",
                                           <<>>, <<>>)))
    after
        application:set_env(nestd, http_max_inflight, 4000)
    end,
    %% Rate limit: 1/s on a fresh route segment sheds with 429
    %% after the burst, then recovers when the limit is restored.
    application:set_env(nestd, http_rate_per_sec, 1),
    try
        Codes = [code_of(http_req(
                           Port, "POST", "/queue/sep-rate/push", Data,
                           <<"{\"message\":\"r\"}">>))
                 || _ <- lists:seq(1, 12)],
        ?assert(count(200, Codes) >= 1),
        ?assert(count(429, Codes) >= 1)
    after
        application:set_env(nestd, http_rate_per_sec, 100000)
    end,
    ok.

http_concurrent_500(Port) ->
    Data = bearer_l(?DATA), Oper = bearer_l(?OPER),
    %% 500 simultaneous real-socket requests, mixed outcomes:
    %% 200 valid KV writes, 100 unauthenticated, 100 data-role on
    %% an operator route, 50 bad JSON, 50 operator metrics.
    Job = fun(I) when I =< 200 ->
                  Key = "/kv/sep-conc/k" ++ integer_to_list(I),
                  Body = iolist_to_binary(
                           ["{\"value\":\"v", integer_to_binary(I),
                            "\"}"]),
                  {valid, code_of(http_req(Port, "PUT", Key, Data, Body))};
             (I) when I =< 300 ->
                  {noauth, code_of(http_req(Port, "GET", "/kv/sep-conc/k1",
                                            <<>>, <<>>))};
             (I) when I =< 400 ->
                  {forbidden, code_of(http_req(Port, "GET", "/metrics",
                                               Data, <<>>))};
             (I) when I =< 450 ->
                  {badjson, code_of(http_req(
                              Port, "POST", "/cell/agent/conc/message",
                              Data, <<"{bad">>))};
             (_I) ->
                  {metrics, code_of(http_req(Port, "GET", "/metrics",
                                             Oper, <<>>))}
          end,
    Results = parallel(500, Job),
    ?assertEqual(500, length(Results)),
    [?assertEqual({Kind, N, Expected},
                  {Kind, count({Kind, Expected}, Results), Expected})
     || {Kind, N, Expected} <- [{valid, 200, 200}, {noauth, 100, 401},
                                {forbidden, 100, 403},
                                {badjson, 50, 400}, {metrics, 50, 200}]],
    %% Every concurrent write landed with its own value.
    [begin
         {200, Body, _} = http_req(
                            Port, "GET",
                            "/kv/sep-conc/k" ++ integer_to_list(I),
                            Data, <<>>),
         ?assertEqual(#{<<"value">> =>
                            <<"v", (integer_to_binary(I))/binary>>},
                      nestd_json:decode(Body))
     end || I <- lists:seq(1, 200)],
    ok.

http_tls(Ctx, HttpPort) ->
    Root = maps:get(root, Ctx),
    {ok, #{cert := Cert, key := Key}} =
        nestd_tls:generate_self_signed(filename:join(Root, "tls")),
    {ok, TlsPid, TlsPort} = nestd_tls:start(0, Cert, Key),
    try
        Data = bearer_l(?DATA), Oper = bearer_l(?OPER),
        ?assertMatch({200, _, _},
                     https_req(TlsPort, "GET", "/health",
                               <<>>, <<>>)),
        %% Verified peer: real CA + leaf (OTP will not
        %% path-validate a self-signed leaf as its own CA).
        {CaCert, LeafCert, LeafKey} = make_ca_leaf(Root),
        {ok, LeafPid, LeafPort} =
            nestd_tls:start(0, LeafCert, LeafKey),
        try
            ?assertMatch({200, _, _},
                         https_req(LeafPort, "GET", "/health",
                                   <<>>, <<>>,
                                   [{verify, verify_peer},
                                    {cacertfile, CaCert},
                                    {server_name_indication,
                                     "localhost"}])),
            {ok, #{cert := OtherCert}} =
                nestd_tls:generate_self_signed(
                  filename:join(Root, "tls2")),
            ?assertMatch({connect_error, _, _},
                         https_req(LeafPort, "GET", "/health",
                                   <<>>, <<>>,
                                   [{verify, verify_peer},
                                    {cacertfile, OtherCert},
                                    {server_name_indication,
                                     "localhost"}]))
        after
            nestd_tls:stop(LeafPid)
        end,
        %% TLS 1.2 and 1.3 both work; TLS 1.1 is refused.
        [?assertEqual(200, code_of(https_req(
                        TlsPort, "GET", "/health", <<>>, <<>>,
                        [{verify, verify_none}, {versions, [V]}])))
         || V <- ['tlsv1.2', 'tlsv1.3']],
        ?assertMatch({connect_error, _, _},
                     https_req(TlsPort, "GET", "/health", <<>>, <<>>,
                               [{verify, verify_none},
                                {versions, ['tlsv1.1']}])),
        %% Full API + RBAC over TLS, identical to plain HTTP.
        ?assertEqual(401, code_of(https_req(TlsPort, "GET", "/metrics",
                                            <<>>, <<>>))),
        ?assertEqual(403, code_of(https_req(TlsPort, "GET", "/metrics",
                                            Data, <<>>))),
        ?assertEqual(200, code_of(https_req(TlsPort, "GET", "/metrics",
                                            Oper, <<>>))),
        ?assertEqual(200, code_of(https_req(
                        TlsPort, "PUT", "/kv/sep/tls", Data,
                        <<"{\"value\":\"over-tls\"}">>))),
        {200, TlsBody, _} = https_req(TlsPort, "GET", "/kv/sep/tls",
                                      Data, <<>>),
        ?assertEqual(#{<<"value">> => <<"over-tls">>},
                     nestd_json:decode(TlsBody)),
        %% Bad JSON / bad query / grammar / limits over TLS are
        %% typed responses, never a dropped connection.
        ?assertEqual(400, code_of(https_req(
                        TlsPort, "POST", "/cell/agent/tls/message",
                        Data, <<"{bad">>))),
        ?assertEqual(400, code_of(https_req(
                        TlsPort, "GET",
                        "/cell/agent/paged/state?limit=abc",
                        Data, <<>>))),
        [?assertEqual(400, code_of(https_raw(TlsPort, Payload)))
         || Payload <-
                [<<"GET /health HTTP/9.9\r\nHost: x\r\n\r\n">>,
                 <<"GET http://evil.example/health HTTP/1.1\r\n"
                   "Host: x\r\n\r\n">>,
                 <<"GET /health HTTP/1.1\r\nHost: x\r\nHost: y\r\n\r\n">>,
                 <<"GET /health HTTP/1.1\r\nHost: x\r\n folded\r\n\r\n">>,
                 iolist_to_binary(
                   ["POST /kv/sep/x HTTP/1.1\r\nHost: x\r\n", Data,
                    "Transfer-Encoding: chunked\r\n"
                    "Content-Length: 2\r\n\r\n{}"])]],
        ?assertEqual(413, code_of(https_req(
                        TlsPort, "PUT", "/kv/sep/tlsbig", Data,
                        iolist_to_binary(
                          ["{\"value\":\"", binary:copy(<<"x">>, 5000),
                           "\"}"])))),
        %% Plain HTTP to the TLS port and TLS to the plain port
        %% both fail closed; both listeners stay healthy.
        ?assert(code_of(http_raw(TlsPort,
                                 <<"GET /health HTTP/1.1\r\n"
                                   "Host: x\r\n\r\n">>)) =/= 200),
        ?assertMatch({connect_error, _, _},
                     https_req(HttpPort, "GET", "/health", <<>>, <<>>)),
        ?assertEqual(200, code_of(https_req(TlsPort, "GET", "/health",
                                            <<>>, <<>>))),
        %% 100 concurrent TLS requests.
        TlsResults = parallel(
                       100,
                       fun(I) ->
                           code_of(https_req(
                                     TlsPort, "GET",
                                     "/kv/sep-conc/k" ++
                                         integer_to_list(I),
                                     Data, <<>>))
                       end),
        ?assertEqual(100, count(200, TlsResults)),
        ok
    after
        nestd_tls:stop(TlsPid)
    end.

%% CA + server leaf via openssl (test fixture only).
make_ca_leaf(Root) ->
    Dir = filename:join(Root, "ca"),
    ok = filelib:ensure_dir(filename:join(Dir, "keep")),
    CaCert = filename:join(Dir, "ca.pem"),
    CaKey = filename:join(Dir, "ca-key.pem"),
    LeafCert = filename:join(Dir, "leaf.pem"),
    LeafKey = filename:join(Dir, "leaf-key.pem"),
    Csr = filename:join(Dir, "leaf.csr"),
    Ext = write_file(filename:join(Dir, "leaf.ext"),
                     <<"subjectAltName=DNS:localhost,IP:127.0.0.1\n"
                       "basicConstraints=critical,CA:FALSE\n"
                       "keyUsage=critical,digitalSignature,"
                       "keyEncipherment\n"
                       "extendedKeyUsage=serverAuth\n">>),
    Cmds = ["openssl req -x509 -newkey rsa:2048 -nodes"
            " -keyout " ++ CaKey ++ " -out " ++ CaCert ++
            " -days 365 -subj /CN=sep-c-ca"
            " -addext basicConstraints=critical,CA:TRUE"
            " -addext keyUsage=critical,keyCertSign,cRLSign",
            "openssl req -newkey rsa:2048 -nodes"
            " -keyout " ++ LeafKey ++ " -out " ++ Csr ++
            " -subj /CN=localhost",
            "openssl x509 -req -in " ++ Csr ++
            " -CA " ++ CaCert ++ " -CAkey " ++ CaKey ++
            " -CAcreateserial -out " ++ LeafCert ++
            " -days 365 -extfile " ++ Ext],
    [_ = os:cmd(C ++ " 2>/dev/null") || C <- Cmds],
    ?assert(filelib:is_regular(CaCert)),
    ?assert(filelib:is_regular(LeafCert)),
    ?assert(filelib:is_regular(LeafKey)),
    {CaCert, LeafCert, LeafKey}.

http_auth_toggles(Port) ->
    %% Explicit opt-outs only: data auth off opens data routes but
    %% operator routes stay signed; operator auth off is admin.
    os:putenv("NESTD_DATA_AUTH", "off"),
    try
        ?assertEqual(200, code_of(http_req(Port, "GET", "/kv/sep/tls",
                                           <<>>, <<>>))),
        ?assertEqual(401, code_of(http_req(Port, "GET",
                                           "/operator/status",
                                           <<>>, <<>>)))
    after
        os:unsetenv("NESTD_DATA_AUTH")
    end,
    os:putenv("NESTD_OPERATOR_AUTH", "off"),
    try
        {200, Body, _} = http_req(Port, "GET", "/operator/status",
                                  <<>>, <<>>),
        ?assert(binary:match(Body, <<"\"role\":\"admin\"">>) =/= nomatch)
    after
        os:unsetenv("NESTD_OPERATOR_AUTH")
    end,
    ?assertEqual(401, code_of(http_req(Port, "GET", "/kv/sep/tls",
                                       <<>>, <<>>))),
    ok.

%% ------------------------------------------------------------------
%% run_deploy_backup
%% ------------------------------------------------------------------

run_deploy_backup() ->
    with_ctx("deploy_backup", fun(Ctx) ->
        deploy_generations(Ctx),
        deploy_concurrent(Ctx),
        deploy_rollback_prune(Ctx),
        deploy_corrupt(Ctx),
        backup_restore_drill(Ctx),
        backup_corrupt(Ctx),
        ok
    end).

make_app(Root, Name, Version) ->
    Dir = filename:join([Root, "apps", Name]),
    write_file(filename:join(Dir, "nestd.yml"),
               <<"http_port: 8787\n">>),
    write_file(filename:join(Dir, "app.txt"), Version),
    write_file(filename:join([Dir, "sub", "deep.txt"]),
               <<"deep-", Version/binary>>),
    write_file(filename:join(Dir, ".hidden"), <<"hidden">>),
    Dir.

bundle_app_txt(Bin) ->
    Tmp = "/tmp/nestd-sep-c-bundle-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:unique_integer([positive])) ++ ".tar",
    ok = file:write_file(Tmp, Bin),
    Dir = Tmp ++ "-x",
    ok = filelib:ensure_dir(filename:join(Dir, "keep")),
    Result = erl_tar:extract(Tmp, [{cwd, Dir}]),
    Content = case Result of
                  ok -> file:read_file(filename:join(Dir, "app.txt"));
                  E -> E
              end,
    file:delete(Tmp),
    file:del_dir_r(Dir),
    Content.

deploy_generations(Ctx) ->
    Root = maps:get(root, Ctx),
    ?assertEqual(none, nestd_deploy:current()),
    ?assertEqual(0, nestd_deploy:current_generation()),
    ?assertEqual([], nestd_deploy:list_generations()),
    ?assertEqual({error, no_previous}, nestd_deploy:rollback()),
    %% Invalid bundles never move the generation.
    ?assertEqual({error, invalid_bundle},
                 nestd_deploy:deploy(filename:join(Root, "missing"))),
    NoManifest = filename:join(Root, "nomanifest"),
    write_file(filename:join(NoManifest, "app.txt"), <<"x">>),
    ?assertEqual({error, invalid_bundle},
                 nestd_deploy:deploy(NoManifest)),
    AFile = write_file(filename:join(Root, "afile"), <<"x">>),
    ?assertEqual({error, invalid_bundle}, nestd_deploy:deploy(AFile)),
    ?assertEqual(0, nestd_deploy:current_generation()),
    %% Symlinks escaping the bundle are refused, not followed.
    LinkApp = make_app(Root, "linkapp", <<"vlink">>),
    Outside = write_file(filename:join(Root, "outside.txt"),
                         <<"outside-secret">>),
    ok = file:make_symlink(Outside,
                           filename:join(LinkApp, "leak.txt")),
    ?assertMatch({error, {symlink_in_bundle, _}},
                 nestd_deploy:deploy(LinkApp)),
    ?assertEqual(0, nestd_deploy:current_generation()),
    file:delete(filename:join(LinkApp, "leak.txt")),
    %% Sequential generations with verifiable content + sha.
    Gens = [begin
                Dir = make_app(Root, "seq" ++ integer_to_list(I),
                               <<"v", (integer_to_binary(I))/binary>>),
                {ok, G} = nestd_deploy:deploy(Dir),
                G
            end || I <- lists:seq(1, 12)],
    ?assertEqual(lists:seq(1, 12), Gens),
    ?assertEqual(12, nestd_deploy:current_generation()),
    ?assertEqual(lists:seq(1, 12), nestd_deploy:list_generations()),
    {ok, Rec} = nestd_deploy:current(),
    ?assertEqual(11, maps:get(previous, Rec)),
    {ok, CurBin} = nestd_deploy:fetch_bundle(12),
    Sha = << <<(hex_c(H)), (hex_c(L))>>
             || <<H:4, L:4>> <= crypto:hash(sha256, CurBin) >>,
    ?assertEqual(Sha, maps:get(sha256, Rec)),
    [begin
         {ok, Bin} = nestd_deploy:fetch_bundle(G),
         ?assertEqual({ok, <<"v", (integer_to_binary(G))/binary>>},
                      bundle_app_txt(Bin))
     end || G <- [1, 6, 12]],
    ?assertEqual(not_found, nestd_deploy:fetch_bundle(999)),
    %% Trailing slash and many-file bundles.
    Many = make_app(Root, "many", <<"vmany">>),
    [write_file(filename:join([Many, "files",
                                "f" ++ integer_to_list(I) ++ ".txt"]),
                binary:copy(<<"data">>, I))
     || I <- lists:seq(1, 100)],
    ?assertEqual({ok, 13}, nestd_deploy:deploy(Many ++ "/")),
    {ok, ManyBin} = nestd_deploy:fetch_bundle(13),
    ?assertEqual({ok, <<"vmany">>}, bundle_app_txt(ManyBin)),
    ok.

hex_c(N) when N < 10 -> $0 + N;
hex_c(N) -> $a + N - 10.

deploy_concurrent(Ctx) ->
    Root = maps:get(root, Ctx),
    Before = nestd_deploy:current_generation(),
    Dirs = [make_app(Root, "conc" ++ integer_to_list(I),
                     <<"c", (integer_to_binary(I))/binary>>)
            || I <- lists:seq(1, 50)],
    Results = parallel(50, fun(I) ->
                               nestd_deploy:deploy(lists:nth(I, Dirs))
                           end),
    Gens = lists:sort([G || {ok, G} <- Results]),
    ?assertEqual(50, length(Gens)),
    ?assertEqual(lists:seq(Before + 1, Before + 50), Gens),
    ?assertEqual(Before + 50, nestd_deploy:current_generation()),
    %% Current bundle verifies against its recorded sha even
    %% though 49 racers wrote bundles for overlapping generations.
    {ok, Rec} = nestd_deploy:current(),
    {ok, CurBin} = nestd_deploy:fetch_bundle(Before + 50),
    Sha = << <<(hex_c(H)), (hex_c(L))>>
             || <<H:4, L:4>> <= crypto:hash(sha256, CurBin) >>,
    ?assertEqual(Sha, maps:get(sha256, Rec)),
    %% Every generation fetches a real, distinct-content bundle.
    Contents = [begin
                    {ok, Bin} = nestd_deploy:fetch_bundle(G),
                    {ok, Txt} = bundle_app_txt(Bin),
                    Txt
                end || G <- Gens],
    ?assertEqual(50, length(lists:usort(Contents))),
    ok.

deploy_rollback_prune(Ctx) ->
    Root = maps:get(root, Ctx),
    Base = nestd_deploy:current_generation(),
    [begin
         Dir = make_app(Root, "rb" ++ integer_to_list(I),
                        <<"r", (integer_to_binary(I))/binary>>),
         {ok, _} = nestd_deploy:deploy(Dir)
     end || I <- lists:seq(1, 3)],
    Top = Base + 3,
    ?assertEqual(Top, nestd_deploy:current_generation()),
    %% Rollback toggles between current and previous, content
    %% verified at each flip.
    ?assertEqual({ok, Top - 1}, nestd_deploy:rollback()),
    {ok, B1} = nestd_deploy:fetch_bundle(Top - 1),
    ?assertEqual({ok, <<"r2">>}, bundle_app_txt(B1)),
    ?assertEqual({ok, Top}, nestd_deploy:rollback()),
    ?assertEqual({ok, Top - 1}, nestd_deploy:rollback()),
    %% Prune never deletes current/previous, whatever Keep says.
    {ok, Deleted0} = nestd_deploy:prune(0),
    ?assertEqual([Top - 1, Top],
                 lists:sort(nestd_deploy:list_generations())),
    ?assert(length(Deleted0) > 0),
    ?assertEqual({ok, Top}, nestd_deploy:rollback()),
    ?assertEqual({ok, []}, nestd_deploy:prune(100)),
    %% Invalid prune counts are typed errors, not crashes.
    ?assertMatch({error, _}, nestd_deploy:prune(-1)),
    ?assertMatch({error, _}, nestd_deploy:prune(<<"2">>)),
    ?assertMatch({error, _}, nestd_deploy:prune(1.5)),
    %% Fresh generations after prune keep increasing (no reuse).
    Dir = make_app(Root, "afterprune", <<"after">>),
    ?assertEqual({ok, Top + 1}, nestd_deploy:deploy(Dir)),
    ?assertEqual([Top - 1, Top, Top + 1],
                 lists:sort(nestd_deploy:list_generations())),
    {ok, Deleted1} = nestd_deploy:prune(2),
    ?assertEqual([Top - 1], Deleted1),
    ?assertEqual(not_found, nestd_deploy:fetch_bundle(Top - 1)),
    ok.

deploy_corrupt(Ctx) ->
    Root = maps:get(root, Ctx),
    Cur = nestd_deploy:current_generation(),
    {ok, Rec} = nestd_deploy:current(),
    Prev = maps:get(previous, Rec),
    %% Corrupt previous bundle: rollback refuses, current stays.
    PrevKey = bundle_key_of(Prev),
    {ok, PrevBin} = nestd_store:get_binary(PrevKey),
    ok = nestd_store:put_binary(PrevKey, <<"corrupt-not-a-tar">>),
    ?assertMatch({error, _}, nestd_deploy:fetch_bundle(Prev)),
    ?assertMatch({error, _}, nestd_deploy:rollback()),
    ?assertEqual(Cur, nestd_deploy:current_generation()),
    ok = nestd_store:put_binary(PrevKey, PrevBin),
    ?assertMatch({ok, _}, nestd_deploy:fetch_bundle(Prev)),
    %% Corrupt current bundle: fetch is a sha mismatch, typed.
    CurKey = bundle_key_of(Cur),
    {ok, CurBin} = nestd_store:get_binary(CurKey),
    <<First, Rest/binary>> = CurBin,
    ok = nestd_store:put_binary(CurKey, <<(First bxor 255), Rest/binary>>),
    ?assertMatch({error, {bundle_sha_mismatch, Cur}},
                 nestd_deploy:fetch_bundle(Cur)),
    ok = nestd_store:put_binary(CurKey, CurBin),
    ?assertMatch({ok, _}, nestd_deploy:fetch_bundle(Cur)),
    %% Corrupt current record: typed errors everywhere, no crash,
    %% and the corrupt record is not silently overwritten.
    Store = maps:get(store, Ctx),
    CurrentPath = filename:join([Store, "deploy", "current"]),
    {ok, CurrentBin} = file:read_file(CurrentPath),
    ok = file:write_file(CurrentPath, <<"garbage">>),
    ?assertMatch({error, {corrupt, _}}, nestd_deploy:current()),
    ?assertEqual(0, nestd_deploy:current_generation()),
    Dir = make_app(Root, "corruptcur", <<"cc">>),
    ?assertMatch({error, _}, nestd_deploy:deploy(Dir)),
    ?assertMatch({error, _}, nestd_deploy:rollback()),
    ?assertEqual({ok, <<"garbage">>}, file:read_file(CurrentPath)),
    ok = file:write_file(CurrentPath, CurrentBin),
    ?assertEqual(Cur, nestd_deploy:current_generation()),
    ok.

%% Store key holding generation Gen's bundle (legacy or
%% sha-suffixed variant), found by listing the deploy prefix.
bundle_key_of(Gen) ->
    Prefix = "deploy/gen-" ++ integer_to_list(Gen),
    Keys = [K || K <- nestd_store:list("deploy"),
                 lists:prefix(Prefix, K),
                 lists:suffix(".tar", K)],
    case Keys of
        [K] -> K;
        _ ->
            %% Winner is named by the generation metadata record.
            case nestd_store:get("deploy/gen-" ++
                                 integer_to_list(Gen) ++ ".meta") of
                {ok, _V, #{bundle := K}} -> K;
                _ -> hd(Keys)
            end
    end.

backup_restore_drill(Ctx) ->
    Root = maps:get(root, Ctx),
    Store = maps:get(store, Ctx),
    %% Seed a representative store: term records, binaries,
    %% nested keys, plus things that must never be backed up.
    [begin
         {ok, _} = nestd_store:put(
                     "drill/k" ++ integer_to_list(I),
                     #{n => I, payload => binary:copy(<<"x">>, I)})
     end || I <- lists:seq(1, 50)],
    ok = nestd_store:put_binary("drill/blob.bin",
                                crypto:strong_rand_bytes(200000)),
    write_file(filename:join(Store, "operator.secret"),
               <<"drill-operator-secret">>),
    write_file(filename:join(Store, ".lock"), <<"lock">>),
    write_file(filename:join(Store, "queues.lock"), <<"lock">>),
    write_file(filename:join([Store, ".locks", "abc.lock", "owner"]),
               <<"stale-lock-owner">>),
    write_file(filename:join(Store, "ghost.tmp.123.456"), <<"tmp">>),
    Out = filename:join([Root, "backups", "drill.snap"]),
    {ok, #{files := N, bytes := Bytes}} = nestd_backup:backup(Out),
    ?assert(N >= 52),
    ?assert(Bytes > 200000),
    {ok, Packed} = file:read_file(Out),
    ?assertEqual(nomatch, binary:match(Packed,
                                       <<"drill-operator-secret">>)),
    {ok, Info} = file:read_file_info(Out),
    ?assertEqual(8#600, element(8, Info) band 8#777),
    %% Restore drill into a fresh dir; verify count + content,
    %% and that secrets/locks/tmp files did not travel.
    Target = filename:join(Root, "restored"),
    {ok, #{files := Restored}} = nestd_backup:restore(Out, Target),
    ?assertEqual(N, Restored),
    [?assertEqual(false, filelib:is_regular(filename:join(Target, F)))
     || F <- ["operator.secret", ".lock", "queues.lock",
              "ghost.tmp.123.456",
              filename:join([".locks", "abc.lock", "owner"])]],
    %% Point the store at the restored dir and read records back
    %% through the real store/deploy APIs.
    application:set_env(nestd, store_dir, Target,
                        [{persistent, true}]),
    try
        [?assertMatch({ok, _, #{n := I}},
                      nestd_store:get("drill/k" ++ integer_to_list(I)))
         || I <- [1, 25, 50]],
        ?assert(nestd_deploy:current_generation() > 0),
        {ok, Blob} = nestd_store:get_binary("drill/blob.bin"),
        ?assertEqual(200000, byte_size(Blob))
    after
        application:set_env(nestd, store_dir, Store,
                            [{persistent, true}])
    end,
    %% Restore refuses non-empty targets and file targets.
    ?assertMatch({error, {restore_target_not_empty, _}},
                 nestd_backup:restore(Out, Target)),
    AFile = write_file(filename:join(Root, "targetfile"), <<"x">>),
    ?assertMatch({error, _}, nestd_backup:restore(Out, AFile)),
    ?assertMatch({error, _},
                 nestd_backup:restore(filename:join(Root, "missing.snap"),
                                      filename:join(Root, "r-missing"))),
    %% Empty existing dir is a valid target.
    Empty = filename:join(Root, "empty-target"),
    ok = filelib:ensure_dir(filename:join(Empty, "keep")),
    ?assertMatch({ok, _}, nestd_backup:restore(Out, Empty)),
    %% Backup whose output lives inside the store does not
    %% recursively include itself.
    InStore = filename:join(Store, "self.snap"),
    {ok, #{files := N1}} = nestd_backup:backup(InStore),
    {ok, #{files := N2}} = nestd_backup:backup(InStore),
    ?assertEqual(N1, N2),
    file:delete(InStore),
    %% Backup to an unwritable shape (path is a directory) is a
    %% typed error.
    ?assertMatch({error, _}, nestd_backup:backup(Root)),
    %% Concurrent backups to distinct outputs all succeed and
    %% restore identically.
    Outs = [filename:join([Root, "conc-backup",
                           "b" ++ integer_to_list(I) ++ ".snap"])
            || I <- lists:seq(1, 20)],
    Results = parallel(20, fun(I) ->
                               nestd_backup:backup(lists:nth(I, Outs))
                           end),
    ?assertEqual(20, length([1 || {ok, _} <- Results])),
    ok.

backup_corrupt(Ctx) ->
    Root = maps:get(root, Ctx),
    Out = filename:join(Root, "corrupt-base.snap"),
    {ok, _} = nestd_backup:backup(Out),
    {ok, Packed} = file:read_file(Out),
    Variants =
        [{"bad-magic", <<"not a snapshot at all">>},
         {"empty", <<>>},
         {"truncated-header", binary:part(Packed, 0, 6)},
         {"truncated-chunk",
          binary:part(Packed, 0, byte_size(Packed) - 10)},
         {"trailing", <<Packed/binary, "trailing-junk">>},
         {"bitflip", flip_byte(Packed, byte_size(Packed) div 2)},
         {"count-inflated",
          <<"NSNP1", 999999:32,
            (binary:part(Packed, 9, byte_size(Packed) - 9))/binary>>},
         {"valid-snap-not-tar", nestd_snap:pack_binary(<<"hello">>)}],
    [begin
         Bad = write_file(filename:join([Root, "corrupt",
                                         Name ++ ".snap"]), Content),
         Target = filename:join([Root, "corrupt", Name ++ "-restore"]),
         ?assertMatch({error, _}, nestd_backup:restore(Bad, Target)),
         %% No partial restore is left behind.
         Left = case file:list_dir(Target) of
                    {ok, Names} -> Names;
                    _ -> []
                end,
         ?assertEqual({Name, []}, {Name, Left})
     end || {Name, Content} <- Variants],
    %% Crafted tars: traversal, absolute paths and symlink entries
    %% are rejected before anything is extracted.
    Outside = write_file(filename:join(Root, "crafted-outside.txt"),
                         <<"crafted">>),
    EvilTars =
        [{"traversal", [{"../evil.txt", Outside},
                        {"ok.txt", Outside}]},
         {"absolute", [{filename:join(Root, "abs-evil.txt"), Outside}]}],
    [begin
         Tar = filename:join([Root, "corrupt", Name ++ ".tar"]),
         ok = erl_tar:create(Tar, Entries),
         {ok, TarBin} = file:read_file(Tar),
         Snap = write_file(filename:join([Root, "corrupt",
                                          Name ++ ".snap"]),
                           nestd_snap:pack_binary(TarBin)),
         Target = filename:join([Root, "corrupt", Name ++ "-restore"]),
         ?assertMatch({error, _}, nestd_backup:restore(Snap, Target)),
         ?assertEqual(false,
                      filelib:is_regular(filename:join(Root, "evil.txt"))),
         ?assertEqual(false,
                      filelib:is_regular(
                        filename:join(Root, "abs-evil.txt")))
     end || {Name, Entries} <- EvilTars],
    %% Symlink entry followed by a file through the link:
    %% hand-crafted ustar (erl_tar:create will not emit one).
    LinkTarBin = iolist_to_binary(
                   [tar_entry("escape", $2, Root, <<>>),
                    tar_entry("escape/pwned.txt", $0, "",
                              <<"pwned">>),
                    tar_entry("real.txt", $0, "", <<"real">>),
                    binary:copy(<<0>>, 1024)]),
    LinkSnap = write_file(
                 filename:join([Root, "corrupt", "link.snap"]),
                 nestd_snap:pack_binary(LinkTarBin)),
    ?assertMatch({error, {unsafe_backup_entry, "escape"}},
                 nestd_backup:restore(
                   LinkSnap,
                   filename:join([Root, "corrupt", "link-restore"]))),
    ?assertEqual(false,
                 filelib:is_regular(filename:join(Root, "pwned.txt"))),
    ok.

%% Minimal ustar entry: 512-byte header + padded content.
tar_entry(Name, TypeFlag, LinkName, Content) ->
    Pad = fun(Bin, Size) ->
              <<Bin/binary,
                (binary:copy(<<0>>, Size - byte_size(Bin)))/binary>>
          end,
    Octal = fun(N, Size) ->
                Digits = list_to_binary(
                           io_lib:format("~*.8.0B", [Size - 1, N])),
                <<Digits/binary, 0>>
            end,
    Header0 = iolist_to_binary(
                [Pad(list_to_binary(Name), 100),
                 Octal(8#644, 8), Octal(0, 8), Octal(0, 8),
                 Octal(byte_size(Content), 12), Octal(0, 12),
                 binary:copy(<<" ">>, 8), <<TypeFlag>>,
                 Pad(list_to_binary(LinkName), 100),
                 <<"ustar", 0, "00">>,
                 binary:copy(<<0>>, 32), binary:copy(<<0>>, 32),
                 Octal(0, 8), Octal(0, 8),
                 binary:copy(<<0>>, 155), binary:copy(<<0>>, 12)]),
    Sum = lists:sum(binary_to_list(Header0)),
    Chk = iolist_to_binary(
            io_lib:format("~6.8.0B", [Sum])),
    Header = <<(binary:part(Header0, 0, 148))/binary,
               Chk/binary, 0, " ",
               (binary:part(Header0, 156, 512 - 156))/binary>>,
    ContentPad = (512 - byte_size(Content) rem 512) rem 512,
    [Header, Content, binary:copy(<<0>>, ContentPad)].

flip_byte(Bin, Pos) ->
    <<Head:Pos/binary, B, Rest/binary>> = Bin,
    <<Head/binary, (B bxor 255), Rest/binary>>.

%% ------------------------------------------------------------------
%% run_container
%% ------------------------------------------------------------------

run_container() ->
    with_ctx("container", fun(Ctx) ->
        os:putenv("NESTD_ALLOW_FAKE", "1"),
        set_tokens(),
        {_Port, _Ws} = start_app(),
        container_config_matrix(),
        container_many(Ctx),
        container_lifecycle(),
        container_files_egress(Ctx),
        ok
    end).

fake_cfg(Class) ->
    #{backend => fake, class => Class, max_instances => 200,
      image => "fake:latest"}.

container_config_matrix() ->
    ?assertEqual([docker, podman, fake], nestd_container:backends()),
    %% Fake gate: refused without the explicit test opt-in.
    os:unsetenv("NESTD_ALLOW_FAKE"),
    ?assertMatch({error, {fake_backend_disabled, _}},
                 nestd_container:validate_config(#{backend => fake})),
    ?assertMatch({error, {fake_backend_disabled, _}},
                 nestd_container:start("gatebox", fake_cfg("gate"))),
    os:putenv("NESTD_ALLOW_FAKE", "1"),
    ?assertEqual(ok, nestd_container:validate_config(
                       #{backend => fake})),
    %% Numeric bounds.
    [?assertMatch({error, {invalid_config, _}},
                  nestd_container:validate_config(C))
     || C <- [#{backend => fake, vcpu => 0},
              #{backend => fake, vcpu => 33},
              #{backend => fake, vcpu => <<"2">>},
              #{backend => fake, mem_mib => 63},
              #{backend => fake, mem_mib => 65537},
              #{backend => fake, max_instances => 0},
              #{backend => fake, max_instances => -1},
              #{backend => fake, max_instances => 1.5}]],
    ?assertEqual(ok, nestd_container:validate_config(
                       #{backend => fake, vcpu => 32,
                         mem_mib => 65536, max_instances => 1})),
    ?assertMatch({error, {unsupported_backend, bogus}},
                 nestd_container:validate_config(#{backend => bogus})),
    ?assertMatch({error, _}, nestd_container:validate_config(not_a_map)),
    ?assertMatch({error, _},
                 nestd_container:start("badcfg", not_a_map)),
    ?assertMatch({error, _}, nestd_container:start("", fake_cfg("x"))),
    ?assertMatch({error, _},
                 nestd_container:start("a/b", fake_cfg("x"))),
    %% Privileged options need the operator gate, every key.
    [?assertMatch({error, {operator_opts_required, _}},
                  nestd_container:validate_config(
                    #{backend => docker, K => true}))
     || K <- [binds, cap_add, networks, host_config, dns,
              docker_socket, privileged, security_opt, extra_hosts,
              hostname]],
    [?assertMatch({error, {operator_opts_required, _}},
                  nestd_container:validate_config(
                    #{backend => docker, network_mode => Mode}))
     || Mode <- ["host", "bridge", <<"host">>]],
    ?assertEqual(ok, nestd_container:validate_config(
                       #{backend => docker, operator => true,
                         binds => ["/tmp:/tmp"],
                         network_mode => "host"})),
    os:putenv("NESTD_CONTAINER_OPERATOR_OPTS", "1"),
    ?assertEqual(ok, nestd_container:validate_config(
                       #{backend => docker, privileged => true})),
    os:unsetenv("NESTD_CONTAINER_OPERATOR_OPTS"),
    %% Hardened defaults.
    Hard = nestd_container:hardened_config(
             #{vcpu => 2, mem_mib => 256,
               ports => [{18080, 8080}, {19090, 9090, "udp"},
                         #{host => 17070, container => 7070}]}),
    ?assertEqual("none", maps:get(network_mode, Hard)),
    ?assertEqual(["ALL"], maps:get(cap_drop, Hard)),
    ?assertEqual(["no-new-privileges:true"],
                 maps:get(security_opt, Hard)),
    ?assertEqual(256, maps:get(pids_limit, Hard)),
    ?assertEqual(268435456, maps:get(memory_bytes, Hard)),
    ?assertEqual(2000000000, maps:get(nano_cpus, Hard)),
    [?assertEqual("127.0.0.1", maps:get(host_ip, P))
     || P <- maps:get(ports, Hard)],
    ok.

container_many(_Ctx) ->
    %% 60 fake containers: start/exec/files/ports/status each.
    Names = ["sep-box-" ++ integer_to_list(I) || I <- lists:seq(1, 60)],
    [begin
         ?assertEqual({ok, Name},
                      nestd_container:start(Name, fake_cfg("many"))),
         {ok, Out} = nestd_container:exec(
                       Name, "echo hello-" ++ Name),
         ?assertEqual(<<"hello-", (list_to_binary(Name))/binary, "\n">>,
                      Out),
         Payload = binary:copy(<<"payload-">>, I),
         ok = nestd_container:file_put(Name, "dir/data.bin", Payload),
         ?assertEqual({ok, Payload},
                      nestd_container:file_get(Name, "dir/data.bin")),
         ok = nestd_container:expose_port(Name, 8000 + I),
         ?assertEqual({ok, [8000 + I]}, nestd_container:ports(Name)),
         {ok, Status} = nestd_container:status(Name),
         ?assertEqual(running, maps:get(state, Status)),
         ?assertEqual(fake, maps:get(backend, Status))
     end || {I, Name} <- lists:enumerate(Names)],
    ?assertEqual(60, length(nestd_container:list())),
    %% Duplicate start is refused and the original is preserved.
    ?assertMatch({error, {already_exists, _}},
                 nestd_container:start(hd(Names), fake_cfg("many"))),
    ?assertEqual(60, length(nestd_container:list())),
    {ok, _} = nestd_container:exec(hd(Names), "echo still-here"),
    %% Concurrent exec + file round-trips across containers.
    Results = parallel(
                60,
                fun(I) ->
                    Name = lists:nth(I, Names),
                    {ok, Out} = nestd_container:exec(
                                  Name, "cat dir/data.bin | wc -c"),
                    ok = nestd_container:file_put(
                           Name, "conc.txt",
                           integer_to_binary(I)),
                    {ok, Back} = nestd_container:file_get(
                                   Name, "conc.txt"),
                    {I, Out, Back}
                end),
    [?assertEqual(integer_to_binary(I), Back)
     || {I, _Out, Back} <- Results],
    %% Class instance limit under concurrency: exactly Max win,
    %% and pausing a winner does not free a slot.
    LimitCfg = #{backend => fake, class => "limited",
                 max_instances => 10},
    Starts = parallel(
               50,
               fun(I) ->
                   nestd_container:start(
                     "sep-limited-" ++ integer_to_list(I), LimitCfg)
               end),
    Winners = [N || {ok, N} <- Starts],
    ?assertEqual(10, length(Winners)),
    ?assertEqual(40, length([1 || {error, {instance_limit, _, _}}
                                       <- Starts])),
    ok = nestd_container:pause(hd(Winners)),
    ?assertMatch({error, {instance_limit, _, _}},
                 nestd_container:start("sep-limited-extra", LimitCfg)),
    [ok = nestd_container:destroy(N) || N <- Winners],
    %% Destroy everything; list empties, status is typed.
    [ok = nestd_container:destroy(N) || N <- Names],
    ?assertEqual([], nestd_container:list()),
    ?assertEqual({error, not_found},
                 nestd_container:status(hd(Names))),
    ?assertEqual(ok, nestd_container:destroy(hd(Names))),
    ok.

container_lifecycle() ->
    Name = "sep-life",
    {ok, Name} = nestd_container:start(Name, fake_cfg("life")),
    %% Exec forms + nonzero exit is a typed failure, not {ok,_}.
    ?assertEqual({ok, <<"hi\n">>},
                 nestd_container:exec(Name, <<"echo hi">>)),
    ?assertEqual({ok, <<"hi\n">>},
                 nestd_container:exec(Name, ["echo", "hi"])),
    ?assertMatch({error, {exec_failed, 3, _, _}},
                 nestd_container:exec(Name, "echo out; exit 3")),
    %% pause/unpause, sleep/wake, stop/wake transitions.
    ok = nestd_container:pause(Name),
    ?assertMatch({error, {not_running, paused}},
                 nestd_container:exec(Name, "echo x")),
    ?assertMatch({error, {not_running, paused}},
                 nestd_container:pause(Name)),
    ok = nestd_container:unpause(Name),
    ok = nestd_container:sleep(Name),
    {ok, Sleeping} = nestd_container:status(Name),
    ?assertEqual(sleeping, maps:get(state, Sleeping)),
    ?assertMatch({error, {not_running, sleeping}},
                 nestd_container:file_get(Name, "x.txt")),
    ok = nestd_container:wake(Name),
    ok = nestd_container:stop(Name),
    {ok, Stopped} = nestd_container:status(Name),
    ?assertEqual(stopped, maps:get(state, Stopped)),
    %% unpause cannot resurrect a stopped container; wake can.
    ?assertMatch({error, _}, nestd_container:unpause(Name)),
    {ok, StillStopped} = nestd_container:status(Name),
    ?assertEqual(stopped, maps:get(state, StillStopped)),
    ok = nestd_container:wake(Name),
    ?assertEqual({ok, <<"back\n">>},
                 nestd_container:exec(Name, "echo back")),
    %% Snapshot / restore / wake-from-snapshot.
    ?assertMatch({error, no_snapshot},
                 nestd_container:restore_snapshot(Name)),
    ok = nestd_container:file_put(Name, "state.txt", <<"state-42">>),
    {ok, Image} = nestd_container:snapshot(Name),
    ?assert(is_list(Image)),
    ok = nestd_container:file_put(Name, "state.txt", <<"changed">>),
    ok = nestd_container:file_put(Name, "extra.txt", <<"extra">>),
    ok = nestd_container:restore_snapshot(Name),
    ?assertEqual({ok, <<"state-42">>},
                 nestd_container:file_get(Name, "state.txt")),
    ?assertEqual({error, not_found},
                 nestd_container:file_get(Name, "extra.txt")),
    ok = nestd_container:file_put(Name, "state.txt", <<"changed2">>),
    ok = nestd_container:sleep(Name),
    ok = nestd_container:wake(Name, #{from_snapshot => true}),
    ?assertEqual({ok, <<"state-42">>},
                 nestd_container:file_get(Name, "state.txt")),
    %% Port validation.
    [?assertMatch({error, _}, nestd_container:expose_port(Name, P))
     || P <- [0, -1, 65536, <<"8080">>, 80.5]],
    ok = nestd_container:expose_port(Name, 8080, 18080),
    ?assertEqual({ok, [8080]}, nestd_container:ports(Name)),
    %% Missing-container operations are typed.
    [?assertEqual({error, not_found}, nestd_container:Op("sep-ghost"))
     || Op <- [status, ports, stop, pause, unpause, sleep, wake,
               snapshot, restore_snapshot]],
    ?assertEqual({error, not_found},
                 nestd_container:exec("sep-ghost", "echo x")),
    ?assertEqual({error, not_found},
                 nestd_container:file_put("sep-ghost", "x", <<"y">>)),
    ok = nestd_container:destroy(Name),
    ok.

container_files_egress(Ctx) ->
    Root = maps:get(root, Ctx),
    Name = "sep-files",
    {ok, Name} = nestd_container:start(Name, fake_cfg("files")),
    %% Binary / empty / large file round-trips.
    [begin
         ok = nestd_container:file_put(Name, Path, Bin),
         ?assertEqual({ok, Bin}, nestd_container:file_get(Name, Path))
     end || {Path, Bin} <- [{"empty.bin", <<>>},
                            {"a/b/c.bin", crypto:strong_rand_bytes(1024)},
                            {"big.bin", binary:copy(<<"0123456789">>,
                                                     100000)}]],
    ?assertEqual({error, not_found},
                 nestd_container:file_get(Name, "missing.bin")),
    %% File API is confined to the container root: traversal,
    %% absolute paths and symlink escapes are refused.
    Escape = filename:join(Root, "escape-target.txt"),
    [?assertMatch({error, _},
                  nestd_container:file_put(Name, P, <<"esc">>))
     || P <- ["../escape-target.txt", "a/../../escape-target.txt",
              Escape, "/etc/sep-c-escape", "..", "a/../.."]],
    ?assertEqual(false, filelib:is_regular(Escape)),
    ?assertMatch({error, _},
                 nestd_container:file_get(Name, "/etc/hostname")),
    ?assertMatch({error, _},
                 nestd_container:file_get(Name, "../outside")),
    {ok, _} = nestd_container:exec(
                Name, "ln -s " ++ Root ++ " link-out"),
    ?assertMatch({error, _},
                 nestd_container:file_put(Name, "link-out/pwned.txt",
                                          <<"pwned">>)),
    ?assertEqual(false,
                 filelib:is_regular(filename:join(Root, "pwned.txt"))),
    ?assertMatch({error, _},
                 nestd_container:file_get(Name, "link-out/empty.yml")),
    ok = nestd_container:destroy(Name),
    %% Firewall rules: policy drop, private deny before any
    %% allow/internet accept, strict IP:port allow entries.
    Rules = nestd_container:firewall_rules(
              #{allow => [<<"8.8.8.8:443">>, <<"10.0.0.5:443">>,
                          <<"evil.example:443">>,
                          <<"8.8.4.4:443; drop">>,
                          <<"8.8.4.4:99999">>, <<"[::1]:443">>],
                enable_internet => true}),
    Text = iolist_to_binary(lists:join(<<"\n">>, Rules)),
    ?assert(binary:match(Text, <<"policy drop">>) =/= nomatch),
    [?assert(binary:match(Text, R) =/= nomatch)
     || R <- nestd_container:private_ranges(),
             binary:match(R, <<":">>) =:= nomatch],
    ?assert(binary:match(Text, <<"8.8.8.8 tcp dport 443 accept">>)
            =/= nomatch),
    ?assertEqual(nomatch, binary:match(Text, <<"evil">>)),
    ?assertEqual(nomatch, binary:match(Text, <<"; drop">>)),
    {DenyPos, _} = binary:match(Text, <<"10.0.0.0/8 drop">>),
    {AllowPos, _} = binary:match(Text, <<"8.8.8.8">>),
    {InetPos, _} = binary:match(Text, <<"oifname">>),
    ?assert(DenyPos < AllowPos),
    ?assert(DenyPos < InetPos),
    NoInet = iolist_to_binary(
               lists:join(<<"\n">>,
                          nestd_container:firewall_rules(#{}))),
    ?assertEqual(nomatch, binary:match(NoInet, <<"accept">>)),
    %% Egress gate: deny by default, exact host:port allowlist,
    %% private/metadata/obfuscated always denied.
    Allow = nestd_egress:parse_allowlist(
              "pypi.org:443, crates.io, EXAMPLE.com:8443, "
              "bad-entry:abc, :443, host:99999, host:0"),
    ?assertEqual(ok, nestd_egress:allowed("pypi.org", 443, Allow)),
    ?assertEqual(ok, nestd_egress:allowed("PYPI.ORG", 443, Allow)),
    ?assertEqual(ok, nestd_egress:allowed("crates.io", 443, Allow)),
    ?assertEqual(ok, nestd_egress:allowed("example.com", 8443, Allow)),
    [?assertEqual({error, not_allowlisted},
                  nestd_egress:allowed(H, P, Allow))
     || {H, P} <- [{"pypi.org", 80}, {"sub.pypi.org", 443},
                   {"evil.example", 443}, {"bad-entry", 443},
                   {"host", 443}]],
    Private = ["127.0.0.1", "127.0.0.1.", "10.1.2.3", "172.16.0.1",
               "172.31.255.255", "192.168.1.1", "169.254.169.254",
               "100.64.0.1", "0.0.0.0", "224.0.0.1", "255.255.255.255",
               "localhost", "foo.localhost", "printer.local",
               "db.internal", "metadata", "metadata.google.internal",
               "::1", "[::1]", "fc00::1", "fd00::1", "fe80::1",
               "::ffff:127.0.0.1", "::ffff:10.0.0.1",
               "2130706433", "0x7f000001", "0177.0.0.1", "127.1",
               "%31%32%37.0.0.1"],
    [begin
         ?assertEqual({H, true}, {H, nestd_egress:private_host(H)}),
         ?assertEqual({error, private_range_denied},
                      nestd_egress:allowed(H, 443, [{H, 443}]))
     end || H <- Private],
    [?assertEqual(false, nestd_egress:private_host(H))
     || H <- ["pypi.org", "8.8.8.8", "172.32.0.1", "100.128.0.1",
              "2606:4700:4700::1111"]],
    %% Fetch: scheme/private/allowlist gates fire before network.
    ?assertMatch({error, {scheme_not_allowed, _}},
                 nestd_egress:fetch("http://pypi.org/", Allow)),
    ?assertEqual({error, private_range_denied},
                 nestd_egress:fetch("https://127.0.0.1/", Allow)),
    ?assertEqual({error, not_allowlisted},
                 nestd_egress:fetch("https://evil.example/", Allow)),
    ?assertEqual({error, not_allowlisted},
                 nestd_egress:fetch("https://pypi.org@evil.example/",
                                    Allow)),
    ?assertMatch({error, _}, nestd_egress:fetch("not a url", Allow)),
    ok.

%% ------------------------------------------------------------------
%% run_fleet
%% ------------------------------------------------------------------

run_fleet() ->
    with_ctx("fleet", fun(Ctx) ->
        fleet_cas_500(),
        fleet_epoch_takeover(),
        fleet_partition(Ctx),
        fleet_self_fence(),
        fleet_corrupt_records(),
        ok
    end).

fleet_cas_500() ->
    %% 500 claimants, one cell: exactly one winner at epoch 1,
    %% everyone else learns the winner; no conflicts/timeouts.
    Results = parallel(
                500,
                fun(I) ->
                    Node = "node-" ++ integer_to_list(I),
                    {Node, nestd_fleet:claim_cell("agent", "hot", Node)}
                end),
    Winners = [N || {N, {ok, 1}} <- Results],
    ?assertEqual(1, length(Winners)),
    [Winner] = Winners,
    Losers = [R || {_N, R} <- Results, R =/= {ok, 1}],
    ?assertEqual(499, length(Losers)),
    [?assertEqual({error, {owned_by, Winner, 1}}, R) || R <- Losers],
    {ok, Owner} = nestd_fleet:owner("agent", "hot"),
    ?assertEqual(Winner, maps:get(node, Owner)),
    ?assertEqual(1, maps:get(epoch, Owner)),
    %% 500 claimants, 500 distinct cells: all win.
    Distinct = parallel(
                 500,
                 fun(I) ->
                     nestd_fleet:claim_cell(
                       "agent", "cell-" ++ integer_to_list(I),
                       "node-" ++ integer_to_list(I))
                 end),
    ?assertEqual(500, count({ok, 1}, Distinct)),
    %% 500 same-node reclaims renew without epoch change or
    %% spurious conflict exhaustion.
    Reclaims = parallel(
                 500,
                 fun(_I) ->
                     nestd_fleet:claim_cell("agent", "hot", Winner)
                 end),
    ?assertEqual(500, count({ok, 1}, Reclaims)),
    %% Raw store CAS: 500 create-if-absent, exactly one applies.
    Cas = parallel(500,
                   fun(I) ->
                       nestd_store:put_cas("sep/cas-hot", I, none)
                   end),
    ?assertEqual(1, count({ok, 1}, Cas)),
    ?assertEqual(499, count({error, conflict}, Cas)),
    %% 200 CAS increments with client retry: no lost update.
    {ok, _} = nestd_store:put("sep/counter", 0),
    Inc = fun Inc() ->
              {ok, Ver, N} = nestd_store:get("sep/counter"),
              case nestd_store:put_cas("sep/counter", N + 1, Ver) of
                  {ok, _} -> ok;
                  {error, conflict} ->
                      timer:sleep(rand:uniform(10)), Inc();
                  {error, {store_lock_timeout, _}} -> Inc()
              end
          end,
    ?assertEqual(200, count(ok, parallel(200, fun(_I) -> Inc() end))),
    ?assertMatch({ok, _, 200}, nestd_store:get("sep/counter")),
    ?assertEqual({ok, local_cas_honoured},
                 nestd_fleet:diagnose_backend()),
    ok.

fleet_epoch_takeover() ->
    %% Short-TTL claim expires; 500 claimants race the takeover:
    %% exactly one wins epoch 2.
    {ok, 1} = nestd_fleet:claim_cell_ttl("agent", "ttl", "node-a", 60),
    ?assertMatch({error, {owned_by, "node-a", 1}},
                 nestd_fleet:claim_cell("agent", "ttl", "node-b")),
    timer:sleep(120),
    Results = parallel(
                500,
                fun(I) ->
                    Node = "taker-" ++ integer_to_list(I),
                    {Node, nestd_fleet:claim_cell_ttl("agent", "ttl", Node, 120000)}
                end),
    Winners = [N || {N, {ok, 2}} <- Results],
    ?assertEqual(1, length(Winners)),
    [Winner] = Winners,
    [?assertEqual({error, {owned_by, Winner, 2}}, R)
     || {_N, R} <- Results, R =/= {ok, 2}],
    %% Epochs only ever increase across forced takeovers.
    Epochs = [begin
                  {ok, _} = nestd_fleet:force_expire_cell("agent", "ttl"),
                  {ok, E} = nestd_fleet:claim_cell(
                              "agent", "ttl",
                              "epoch-node-" ++ integer_to_list(I)),
                  E
              end || I <- lists:seq(1, 20)],
    ?assertEqual(lists:seq(3, 22), Epochs),
    %% Release by non-owner refused; by owner frees for epoch+1.
    {ok, 1} = nestd_fleet:claim_cell("agent", "rel", "node-a"),
    ?assertMatch({error, {owned_by, "node-a"}},
                 nestd_fleet:release_cell("agent", "rel", "node-b")),
    ?assertEqual(ok, nestd_fleet:release_cell("agent", "rel", "node-a")),
    ?assertEqual({ok, 2},
                 nestd_fleet:claim_cell("agent", "rel", "node-b")),
    ?assertEqual(ok, nestd_fleet:release_cell("agent", "ghost",
                                               "node-a")),
    ?assertEqual({error, not_found},
                 nestd_fleet:force_expire_cell("agent", "ghost")),
    %% Guarded state: stale and future epochs can never write;
    %% acked watermark survives takeover, stale data does not
    %% resurrect over it.
    application:set_env(nestd, node_id, "guard-a",
                        [{persistent, true}]),
    {ok, 1} = nestd_fleet:claim_cell("agent", "guard", "guard-a"),
    {ok, _} = nestd_fleet:write_state_guarded("agent", "guard", 1,
                                              #{count => 1}),
    ?assertMatch({error, {unknown_epoch, 99, 1}},
                 nestd_fleet:write_state_guarded("agent", "guard", 99,
                                                 #{count => 99})),
    {ok, _} = nestd_fleet:force_expire_cell("agent", "guard"),
    application:set_env(nestd, node_id, "guard-b",
                        [{persistent, true}]),
    {ok, 2} = nestd_fleet:claim_cell("agent", "guard", "guard-b"),
    ?assertMatch({error, {stale_epoch, 1, 2}},
                 nestd_fleet:write_state_guarded("agent", "guard", 1,
                                                 #{count => 111})),
    ?assertEqual({ok, 2, #{count => 1}},
                 nestd_fleet:read_state_guarded("agent", "guard")),
    {ok, _} = nestd_fleet:write_state_guarded("agent", "guard", 2,
                                              #{count => 2}),
    ?assertEqual({ok, 2, #{count => 2}},
                 nestd_fleet:read_state_guarded("agent", "guard")),
    %% renew_cell: only the current epoch of this node renews.
    ?assertEqual(ok, nestd_fleet:renew_cell("default", "agent",
                                            "guard", 2)),
    ?assertMatch({error, _},
                 nestd_fleet:renew_cell("default", "agent", "guard", 1)),
    application:set_env(nestd, node_id, "sep-c-node",
                        [{persistent, true}]),
    ok.

fleet_partition(Ctx) ->
    Root = maps:get(root, Ctx),
    StoreA = maps:get(store, Ctx),
    StoreB = filename:join(Root, "store-partition-b"),
    ok = filelib:ensure_dir(filename:join(StoreB, "keep")),
    %% Partition: each side sees its own store, so each side can
    %% claim epoch 1 locally. Safety comes from the shared-store
    %% CAS + epoch fence once healed, not from distribution.
    application:set_env(nestd, store_dir, StoreA, [{persistent, true}]),
    application:set_env(nestd, node_id, "part-a", [{persistent, true}]),
    {ok, 1} = nestd_fleet:claim_cell("agent", "part", "part-a"),
    {ok, _} = nestd_fleet:write_state_guarded("agent", "part", 1,
                                              #{side => a}),
    application:set_env(nestd, store_dir, StoreB, [{persistent, true}]),
    application:set_env(nestd, node_id, "part-b", [{persistent, true}]),
    {ok, 1} = nestd_fleet:claim_cell("agent", "part", "part-b"),
    {ok, _} = nestd_fleet:write_state_guarded("agent", "part", 1,
                                              #{side => b}),
    %% Heal onto A: B's epoch-1 write is fenced by A's ownership.
    application:set_env(nestd, store_dir, StoreA, [{persistent, true}]),
    ?assertMatch({error, {owned_by, "part-a", 1}},
                 nestd_fleet:write_state_guarded("agent", "part", 1,
                                                 #{side => b})),
    ?assertEqual({ok, 1, #{side => a}},
                 nestd_fleet:read_state_guarded("agent", "part")),
    %% A expires, B takes over at epoch 2 on the healed store;
    %% A's stale epoch-1 writes stay fenced forever.
    {ok, _} = nestd_fleet:force_expire_cell("agent", "part"),
    {ok, 2} = nestd_fleet:claim_cell("agent", "part", "part-b"),
    {ok, _} = nestd_fleet:write_state_guarded("agent", "part", 2,
                                              #{side => b2}),
    application:set_env(nestd, node_id, "part-a", [{persistent, true}]),
    ?assertMatch({error, {stale_epoch, 1, 2}},
                 nestd_fleet:write_state_guarded("agent", "part", 1,
                                                 #{side => a})),
    ?assertEqual({ok, 2, #{side => b2}},
                 nestd_fleet:read_state_guarded("agent", "part")),
    application:set_env(nestd, node_id, "sep-c-node",
                        [{persistent, true}]),
    %% Backend config: invalid installs nothing; bucket config
    %% validates before installing; local restores cleanly.
    ?assertEqual(local, nestd_fleet:backend()),
    ?assertMatch({error, _}, nestd_fleet:configure_backend(tape)),
    ?assertMatch({error, {missing_bucket_config, _}},
                 nestd_fleet:configure_backend({bucket, #{}})),
    ?assertMatch({error, _},
                 nestd_fleet:apply_config(
                   #{"store_backend" => "bucket"})),
    ?assertEqual(local, nestd_fleet:backend()),
    {ok, {bucket, _}} = nestd_fleet:apply_config(
                          #{"store_backend" => "bucket",
                            "bucket_endpoint" => "http://127.0.0.1:1",
                            "bucket" => "b", "bucket_access" => "ak",
                            "bucket_secret" => "sk"}),
    ?assertMatch({bucket, _}, nestd_fleet:backend()),
    ?assertEqual({ok, local}, nestd_fleet:configure_backend(local)),
    ?assertEqual({ok, local_cas_honoured},
                 nestd_fleet:diagnose_backend()),
    ok.

fleet_self_fence() ->
    %% Lease renew after expiry is refused (no resurrection).
    {ok, _} = nestd_fleet:acquire_lease("fence-node", 10000),
    {ok, _} = nestd_fleet:renew_lease("fence-node", 10000),
    {ok, _} = nestd_fleet:force_expire_lease("fence-node"),
    ?assertMatch({error, _}, nestd_fleet:renew_lease("fence-node",
                                                     10000)),
    %% Takeover by a new incarnation of the same node id bumps
    %% the version; the old incarnation's version-checked renew
    %% is refused even though the node name matches.
    {ok, OldVer} = nestd_fleet:acquire_lease("fence-node", 10000),
    {ok, _} = nestd_fleet:force_expire_lease("fence-node"),
    {ok, NewVer} = nestd_fleet:acquire_lease("fence-node", 10000),
    ?assert(NewVer =/= OldVer),
    ?assertMatch({error, _},
                 nestd_fleet:renew_lease("fence-node", 10000, OldVer)),
    ?assertMatch({ok, _},
                 nestd_fleet:renew_lease("fence-node", 10000, NewVer)),
    %% Live fleet process self-fences when its lease is taken
    %% over: it stops with {shutdown, self_fenced} instead of
    %% accepting work on a lease it no longer holds.
    process_flag(trap_exit, true),
    {ok, FleetPid} = nestd_fleet:start_link(
                       #{node => "live-node", ttl_ms => 300}),
    ?assertEqual(true, nestd_fleet:accepting()),
    {ok, _} = nestd_fleet:force_expire_lease("live-node"),
    {ok, _} = nestd_fleet:acquire_lease("live-node", 10000),
    receive
        {'EXIT', FleetPid, {shutdown, self_fenced}} -> ok
    after 5000 -> error(fleet_did_not_self_fence)
    end,
    ?assertEqual(false, is_process_alive(FleetPid)),
    %% A fenced-at-init fleet (lease held by another record)
    %% reports not-accepting and recovers once the lease frees.
    {ok, _} = nestd_store:put(
                "nodes/blocked-node/lease",
                #{node => "other-node",
                  expires_ms =>
                      erlang:system_time(millisecond) + 60000,
                  ttl_ms => 300}),
    {ok, BlockedPid} = nestd_fleet:start_link(
                         #{node => "blocked-node", ttl_ms => 300}),
    ?assertEqual(false, nestd_fleet:accepting()),
    ok = nestd_store:delete("nodes/blocked-node/lease"),
    timer:sleep(700),
    ?assertEqual(true, nestd_fleet:accepting()),
    unlink(BlockedPid),
    exit(BlockedPid, shutdown),
    timer:sleep(100),
    process_flag(trap_exit, false),
    ok.

fleet_corrupt_records() ->
    %% Wrong-shape owner/lease records are typed errors, never
    %% case_clause crashes, and are not overwritten by claimants.
    {ok, _} = nestd_store:put("cells/agent/corrupt/own",
                              #{bogus => true}),
    ?assertMatch({error, _},
                 nestd_fleet:claim_cell("agent", "corrupt", "node-x")),
    ?assertMatch({error, _}, nestd_fleet:owner("agent", "corrupt")),
    ?assertMatch({error, _},
                 nestd_fleet:release_cell("agent", "corrupt", "node-x")),
    ?assertMatch({error, _},
                 nestd_fleet:force_expire_cell("agent", "corrupt")),
    ?assertMatch({ok, _, #{bogus := true}},
                 nestd_store:get("cells/agent/corrupt/own")),
    {ok, _} = nestd_store:put("nodes/corrupt-node/lease", not_a_map),
    ?assertMatch({error, _},
                 nestd_fleet:acquire_lease("corrupt-node", 1000)),
    ?assertMatch({error, _},
                 nestd_fleet:renew_lease("corrupt-node", 1000)),
    ?assertMatch({error, _},
                 nestd_fleet:force_expire_lease("corrupt-node")),
    %% Garbage bytes in the owner file: corrupt, not not_found.
    Store = nestd_store:dir(),
    OwnPath = filename:join([Store, "cells", "agent", "garbage",
                             "own"]),
    write_file(OwnPath, <<"garbage-bytes">>),
    ?assertMatch({error, {corrupt, _}},
                 nestd_fleet:claim_cell("agent", "garbage", "node-x")),
    ?assertEqual({ok, <<"garbage-bytes">>}, file:read_file(OwnPath)),
    ok.

%% ------------------------------------------------------------------
%% run_config_secrets
%% ------------------------------------------------------------------

run_config_secrets() ->
    with_ctx("config_secrets", fun(Ctx) ->
        config_strict_matrix(Ctx),
        config_apply_matrix(Ctx),
        env_expand_matrix(),
        secrets_plain_encrypted(),
        secrets_concurrent(),
        secrets_migrate_corrupt(Ctx),
        ok
    end).

cfg_file(Ctx, Name, Content) ->
    write_file(filename:join([maps:get(root, Ctx), "cfg", Name]),
               Content).

config_strict_matrix(Ctx) ->
    %% Every known key loads strict.
    AllKnown = iolist_to_binary(
                 [[K, ": value\n"]
                  || K <- nestd_config:known_keys(),
                     not lists:prefix("features.", K)] ++
                 ["features:\n"] ++
                 [["  ", F, ": off\n"]
                  || F <- [atom_to_list(X)
                           || X <- nestd_features:known()]]),
    {ok, Cfg} = nestd_config:load_strict(
                  cfg_file(Ctx, "all-known.yml", AllKnown)),
    ?assertEqual("value", maps:get("http_port", Cfg)),
    ?assertEqual("off", maps:get("features.pg", Cfg)),
    %% Strict rejections: {content, expected error tag}.
    Cases =
        [{<<"bogus_key: 1\n">>, unknown_keys},
         {<<"http_port: 1\nhttp_port: 2\n">>, duplicate_config_keys},
         {<<"features:\n  pg: off\n  pg: on\n">>,
          duplicate_config_keys},
         {<<"features:\n  nosuchfeature: off\n">>, unknown_keys},
         {<<"http_port 9999\n">>, malformed_config},
         {<<": value\n">>, malformed_config},
         {<<"http port: 1\n">>, malformed_config},
         {<<"http_port!: 1\n">>, malformed_config},
         {<<255, 254, ": 1\n">>, config_encoding},
         {<<"http_port: 1\n  indented_unknown: 2\n">>, unknown_keys}],
    [begin
         Path = cfg_file(Ctx, "case-" ++
                             integer_to_list(
                               erlang:unique_integer([positive])) ++
                             ".yml", Content),
         ?assertMatch({error, {Tag, _}},
                      nestd_config:load_strict(Path))
     end || {Content, Tag} <- Cases],
    ?assertMatch({error, {config_read, _, enoent}},
                 nestd_config:load_strict(
                   filename:join(maps:get(root, Ctx), "missing.yml"))),
    ?assertMatch({error, {config_read, _, _}},
                 nestd_config:load_strict(maps:get(root, Ctx))),
    %% BOM/CRLF/comments/blank lines; values keep colons, quotes
    %% and inline comments verbatim (flat parser, no YAML magic).
    Good = cfg_file(Ctx, "good.yml",
                    <<16#EF, 16#BB, 16#BF,
                      "# comment\r\n\r\n"
                      "http_port: 18961\r\n"
                      "bucket_endpoint: https://s3.example:9000/x\r\n"
                      "node_id: \"quoted-node\"\r\n"
                      "assets_dir: /tmp/a # not-a-comment\r\n"
                      "features:\r\n  pg: off\r\n"
                      "store_dir: /tmp/store\r\n">>),
    {ok, GoodCfg} = nestd_config:load_strict(Good),
    ?assertEqual("18961", maps:get("http_port", GoodCfg)),
    ?assertEqual("https://s3.example:9000/x",
                 maps:get("bucket_endpoint", GoodCfg)),
    ?assertEqual("\"quoted-node\"", maps:get("node_id", GoodCfg)),
    ?assertEqual("/tmp/a # not-a-comment",
                 maps:get("assets_dir", GoodCfg)),
    ?assertEqual("off", maps:get("features.pg", GoodCfg)),
    %% A top-level key after the features section is top-level.
    ?assertEqual("/tmp/store", maps:get("store_dir", GoodCfg)),
    %% Extra keys are allowed only when named.
    Extra = cfg_file(Ctx, "extra.yml", <<"custom_key: 1\n">>),
    ?assertMatch({error, {unknown_keys, ["custom_key"]}},
                 nestd_config:load_strict(Extra)),
    ?assertMatch({ok, _},
                 nestd_config:load_strict(Extra, ["custom_key"])),
    %% store_backend_config matrix (pure).
    ?assertEqual({ok, local}, nestd_config:store_backend_config(#{})),
    ?assertEqual({ok, local},
                 nestd_config:store_backend_config(
                   #{"store_backend" => "local"})),
    ?assertMatch({error, {invalid_store_backend, "tape"}},
                 nestd_config:store_backend_config(
                   #{"store_backend" => "tape"})),
    ?assertMatch({error, {invalid_store_backend, "BUCKET"}},
                 nestd_config:store_backend_config(
                   #{"store_backend" => "BUCKET"})),
    [begin
         Full = #{"store_backend" => "bucket",
                  "bucket_endpoint" => "http://127.0.0.1:9000",
                  "bucket" => "b", "bucket_access" => "ak",
                  "bucket_secret" => "sk"},
         ?assertMatch({error, {missing_bucket_config, _}},
                      nestd_config:store_backend_config(
                        maps:remove(Missing, Full))),
         ?assertMatch({error, {missing_bucket_config, _}},
                      nestd_config:store_backend_config(
                        Full#{Missing => ""}))
     end || Missing <- ["bucket_endpoint", "bucket",
                        "bucket_access", "bucket_secret"]],
    {ok, {bucket, BucketCfg}} =
        nestd_config:store_backend_config(
          #{"store_backend" => "bucket",
            "bucket_endpoint" => "http://127.0.0.1:9000",
            "bucket" => "b", "bucket_access" => "ak",
            "bucket_secret" => "sk"}),
    ?assertEqual("us-east-1", maps:get(region, BucketCfg)),
    ok.

%% Snapshot/restore the whole nestd app env + relevant OS env so
%% each apply_env_config case starts from the same baseline.
snapshot_env() ->
    {[{K, application:get_env(nestd, K)} || K <- app_env_keys()],
     [{K, os:getenv(K)} || K <- os_env_names()]}.

restore_env({App, Os}) ->
    [application:unset_env(nestd, K) || K <- app_env_keys()],
    [case V of
         undefined -> ok;
         {ok, Val} ->
             application:set_env(nestd, K, Val, [{persistent, true}])
     end || {K, V} <- App],
    [os:unsetenv(K) || K <- os_env_names()],
    [case V of
         false -> ok;
         _ -> os:putenv(K, V)
     end || {K, V} <- Os],
    ok.

config_apply_matrix(Ctx) ->
    set_tokens(),
    Base = snapshot_env(),
    try
        %% {config content | none, [{env, value}], ok | error}
        IntCases =
            lists:append(
              [[{iolist_to_binary([K, ": ", V, "\n"]), [], Expect}
                || {V, Expect} <- Values]
               || {K, Values} <-
                      [{"http_port",
                        [{"0", error}, {"1", ok}, {"65535", ok},
                         {"65536", error}, {"-1", error},
                         {"abc", error}, {"1.5", error},
                         {"", error}, {" 8787 ", ok}]},
                       {"ws_port", [{"0", error}, {"65536", error}]},
                       {"tls_port", [{"0", error}, {"-1", error}]},
                       {"idle_ms", [{"-1", error}, {"0", ok}]},
                       {"lease_ttl_ms", [{"0", error}, {"1", ok}]},
                       {"max_body_bytes", [{"0", error}, {"1", ok}]},
                       {"max_connections", [{"0", error}]},
                       {"http_rate_per_sec", [{"0", error}]},
                       {"http_max_inflight", [{"0", error}]},
                       {"sqlite_pool_size",
                        [{"0", error}, {"1025", error}]},
                       {"cell_history_cap", [{"-1", error},
                                             {"0", ok}]}]]),
        Cases = IntCases ++
            [{<<"http_port: 19001\nws_port: 19001\n">>, [], error},
             {<<"store_dir: \n">>, [], error},
             {<<"node_id: \n">>, [], error},
             {<<"data_token: short\n">>, [], error},
             {<<"operator_token: short\n">>, [], error},
             {<<"admin_token: short\n">>, [], error},
             {<<"secret_store_key: \n">>, [], error},
             {<<"features:\n  pg: banana\n">>, [], error},
             {<<"features: banana\n">>, [], error},
             {<<"features:\n  pg: off\n">>, [], ok},
             {<<"data_auth: banana\n">>, [], error},
             {<<"data_auth: yes\n">>, [], ok},
             {<<"data_auth: off\n">>, [], ok},
             {<<"queue_sync: maybe\n">>, [], error},
             {<<"container_backend: bogus\n">>, [], error},
             {<<"container_backend: podman\n">>, [], ok},
             {<<"cell_state_backend: bogus\n">>, [], error},
             {<<"rpc_bindings: nocolon\n">>, [], error},
             {<<"rpc_bindings: a:b,c:d\n">>, [], ok},
             {<<"store_backend: tape\n">>, [], error},
             {<<"store_backend: bucket\n">>, [], error},
             {none, [{"NESTD_HTTP_PORT", "99999"}], error},
             {none, [{"NESTD_HTTP_PORT", "abc"}], error},
             {none, [{"NESTD_HTTP_PORT", ""}], error},
             {none, [{"NESTD_BIND", "not-an-ip"}], error},
             {none, [{"NESTD_BIND", "127.0.0.1"}], ok},
             {none, [{"NESTD_BIND", "0.0.0.0"}], ok},
             {none, [{"NESTD_FEATURE_PG", "banana"}], error},
             {none, [{"NESTD_FEATURE_PG", "off"}], ok},
             {none, [{"NESTD_OPERATOR_AUTH", "banana"}], error},
             {none, [{"NESTD_OPERATOR_AUTH", "OFF"}], error},
             {none, [{"NESTD_OPERATOR_AUTH", "off"}], ok},
             {none, [{"NESTD_DATA_AUTH", "banana"}], error},
             {none, [{"NESTD_DATA_TOKEN", ""}], error},
             {none, [{"NESTD_DATA_TOKEN", "short"}], error},
             {none, [{"NESTD_STORE_DIR", ""}], error},
             {none, [{"NESTD_SECRET_KEY", ""}], error},
             {none, [{"NESTD_ALLOW_FAKE", "banana"}], error},
             {none, [{"NESTD_ALLOW_FAKE", "1"}], ok},
             {none, [{"NESTD_CONTAINER_OPERATOR_OPTS", "yes"}],
              error},
             {none, [{"NESTD_STORE_BACKEND", "tape"}], error},
             {none, [{"NESTD_STORE_BACKEND", "bucket"}], error},
             {none, [{"NESTD_TLS_PORT", "0"}], error},
             {none, [{"NESTD_TLS_PORT", "abc"},
                     {"NESTD_TLS_CERT_FILE", "/tmp/x.pem"},
                     {"NESTD_TLS_KEY_FILE", "/tmp/y.pem"}], error},
             {none, [{"NESTD_TLS_PORT", "0"},
                     {"NESTD_TLS_CERT_FILE", "/tmp/missing-cert.pem"},
                     {"NESTD_TLS_KEY_FILE", "/tmp/missing-key.pem"}],
              error}],
        [begin
             restore_env(Base),
             case Content of
                 none ->
                     os:putenv("NESTD_CONFIG",
                               cfg_file(Ctx, "matrix-empty.yml",
                                        <<"# empty\n">>));
                 _ ->
                     os:putenv("NESTD_CONFIG",
                               cfg_file(Ctx, "matrix.yml", Content))
             end,
             [os:putenv(K, V) || {K, V} <- Env],
             Result = nestd_app:apply_env_config(),
             case Expect of
                 ok -> ?assertEqual({Content, Env, ok},
                                    {Content, Env, Result});
                 error ->
                     ?assertEqual({Content, Env, error},
                                  {Content, Env,
                                   case Result of
                                       {error, _} -> error;
                                       _ -> Result
                                   end}),
                     %% Failed apply is transactional: app env is
                     %% exactly the pre-apply baseline again.
                     After = [{K, application:get_env(nestd, K)}
                              || K <- app_env_keys()],
                     ?assertEqual(element(1, Base), After)
             end
         end || {Content, Env, Expect} <- Cases],
        %% Credential collisions fail boot validation.
        restore_env(Base),
        os:putenv("NESTD_DATA_TOKEN", ?OPER),
        ?assertMatch({error, {credentials_must_differ, _, _}},
                     nestd_app:apply_env_config()),
        restore_env(Base),
        os:putenv("NESTD_DATA_TOKEN", ?SECRET),
        ?assertMatch({error, data_token_equals_operator_secret},
                     nestd_app:apply_env_config()),
        %% Env wins over config file for the same setting.
        restore_env(Base),
        os:putenv("NESTD_CONFIG",
                  cfg_file(Ctx, "precedence.yml",
                           <<"http_port: 19011\n"
                             "node_id: cfg-node\n">>)),
        os:putenv("NESTD_HTTP_PORT", "19012"),
        ?assertEqual(ok, nestd_app:apply_env_config()),
        ?assertEqual(19012, application:get_env(nestd, http_port, 0)),
        ?assertEqual("cfg-node",
                     application:get_env(nestd, node_id, "")),
        ok
    after
        restore_env(Base)
    end.

env_expand_matrix() ->
    Vars = ["SEP_C_A", "SEP_C_B", "SEP_C_SELF", "SEP_C_HELLO",
            "SEP_C_NESTED"],
    try
        os:putenv("SEP_C_HELLO", "hello"),
        os:putenv("SEP_C_NESTED", "${SEP_C_HELLO}-world"),
        os:putenv("SEP_C_SELF", "${SEP_C_SELF}"),
        os:putenv("SEP_C_A", "${SEP_C_B}"),
        os:putenv("SEP_C_B", "${SEP_C_A}"),
        ?assertEqual("hello", nestd_env:expand("${SEP_C_HELLO}")),
        ?assertEqual("hello-world",
                     nestd_env:expand("${SEP_C_NESTED}")),
        ?assertEqual("hello/hello",
                     nestd_env:expand("${SEP_C_HELLO}/${SEP_C_HELLO}")),
        ?assertEqual("", nestd_env:expand("${SEP_C_SELF}")),
        ?assertEqual("", nestd_env:expand("${SEP_C_A}")),
        ?assertEqual("x", nestd_env:expand("x${SEP_C_UNSET_XYZ}")),
        ?assertEqual("${sep_c_hello}",
                     nestd_env:expand("${sep_c_hello}")),
        ?assertEqual("${}", nestd_env:expand("${}")),
        ?assertEqual("$SEP_C_HELLO",
                     nestd_env:expand("$SEP_C_HELLO")),
        ?assertEqual(<<"hello">>,
                     list_to_binary(
                       nestd_env:expand(<<"${SEP_C_HELLO}">>))),
        ?assertEqual({ok, "hello"}, nestd_env:get_secret("SEP_C_HELLO")),
        ?assertEqual({error, not_set},
                     nestd_env:get_secret("SEP_C_UNSET_XYZ")),
        ?assertEqual("se***et", nestd_env:redact("secret")),
        ?assertEqual("***", nestd_env:redact("abc")),
        ?assertEqual("***", nestd_env:redact(<<>>)),
        ok
    after
        [os:unsetenv(V) || V <- Vars]
    end.

secrets_plain_encrypted() ->
    %% Plain mode (no key): metadata says encrypted=false.
    application:unset_env(nestd, secret_store_key),
    os:unsetenv("NESTD_SECRET_KEY"),
    ?assertEqual(not_found, nestd_secrets:get("sep-missing")),
    ?assertEqual({ok, 1}, nestd_secrets:put("sep-api", <<"v1">>)),
    ?assertEqual({ok, <<"v1">>, 1}, nestd_secrets:get("sep-api")),
    ?assertEqual({ok, 2}, nestd_secrets:rotate("sep-api", <<"v2">>)),
    ?assertEqual({ok, <<"v2">>, 2}, nestd_secrets:get("sep-api")),
    ?assertEqual({ok, <<"v1">>, 1},
                 nestd_secrets:get_previous("sep-api")),
    ?assertEqual(current, nestd_secrets:verify("sep-api", <<"v2">>)),
    ?assertEqual(previous, nestd_secrets:verify("sep-api", <<"v1">>)),
    ?assertEqual(invalid, nestd_secrets:verify("sep-api", <<"no">>)),
    ?assertEqual(not_found, nestd_secrets:verify("sep-missing", <<"x">>)),
    Diag0 = nestd_secrets:diagnose(),
    ?assertEqual(false, maps:get(encrypted, Diag0)),
    ?assert(lists:member({"sep-api", 2, false},
                         nestd_secrets:list())),
    ok = nestd_secrets:expire_previous("sep-api"),
    ?assertEqual(not_found, nestd_secrets:get_previous("sep-api")),
    ?assertEqual(invalid, nestd_secrets:verify("sep-api", <<"v1">>)),
    ?assertEqual({error, not_found},
                 nestd_secrets:expire_previous("sep-missing")),
    %% Invalid names/values are typed, never stored.
    [?assertMatch({error, _}, nestd_secrets:put(N, V))
     || {N, V} <- [{"", <<"x">>}, {123, <<"x">>},
                   {"sep-bad", 123}, {"sep-bad", #{a => 1}}]],
    ?assertEqual(not_found, nestd_secrets:get("sep-bad")),
    %% 100 plain secrets round-trip; unicode + large values.
    [?assertEqual({ok, 1},
                  nestd_secrets:put("sep-many-" ++ integer_to_list(I),
                                    <<"value-", (integer_to_binary(I))/binary>>))
     || I <- lists:seq(1, 100)],
    ?assertEqual({ok, 1},
                 nestd_secrets:put("sep-unicode",
                                   <<"héllo-🔐"/utf8>>)),
    Big = crypto:strong_rand_bytes(100000),
    ?assertEqual({ok, 1}, nestd_secrets:put("sep-big", Big)),
    ?assertEqual({ok, Big, 1}, nestd_secrets:get("sep-big")),
    %% Configuring a key refuses plain entries (no downgrade);
    %% new writes are AES-GCM and plaintext is not in the store.
    application:set_env(nestd, secret_store_key,
                        <<"sep-c-secret-key-material">>),
    ?assertMatch({error, plain_secret_refused_key_configured},
                 nestd_secrets:get("sep-api")),
    ?assertEqual({ok, 1},
                 nestd_secrets:put("sep-enc", <<"topsecret-value">>)),
    ?assertEqual({ok, <<"topsecret-value">>, 1},
                 nestd_secrets:get("sep-enc")),
    {ok, StateBin} = file:read_file(
                       filename:join(nestd_store:dir(),
                                     "secrets/state")),
    ?assertEqual(nomatch, binary:match(StateBin,
                                       <<"topsecret-value">>)),
    Diag1 = nestd_secrets:diagnose(),
    ?assertEqual(true, maps:get(encrypted, Diag1)),
    %% Rotation under encryption keeps previous verifiable.
    ?assertEqual({ok, 2},
                 nestd_secrets:rotate("sep-enc", <<"topsecret-2">>)),
    ?assertEqual(previous,
                 nestd_secrets:verify("sep-enc", <<"topsecret-value">>)),
    ?assertEqual(current,
                 nestd_secrets:verify("sep-enc", <<"topsecret-2">>)),
    %% Wrong key / no key / empty key are typed failures.
    application:set_env(nestd, secret_store_key, <<"wrong-key">>),
    ?assertEqual({error, decrypt_failed}, nestd_secrets:get("sep-enc")),
    application:unset_env(nestd, secret_store_key),
    ?assertEqual({error, secret_key_not_configured},
                 nestd_secrets:get("sep-enc")),
    os:putenv("NESTD_SECRET_KEY", ""),
    ?assertEqual({error, empty_secret_key},
                 nestd_secrets:put("sep-enc2", <<"x">>)),
    ?assertEqual({error, empty_secret_key},
                 nestd_secrets:get("sep-enc")),
    os:putenv("NESTD_SECRET_KEY", "sep-c-secret-key-material"),
    ?assertEqual({ok, <<"topsecret-2">>, 2},
                 nestd_secrets:get("sep-enc")),
    %% App-env key wins over OS env key.
    application:set_env(nestd, secret_store_key, <<"wrong-key">>),
    ?assertEqual({error, decrypt_failed}, nestd_secrets:get("sep-enc")),
    application:set_env(nestd, secret_store_key,
                        <<"sep-c-secret-key-material">>),
    ?assertEqual({ok, <<"topsecret-2">>, 2},
                 nestd_secrets:get("sep-enc")),
    ok = nestd_secrets:delete("sep-enc"),
    ?assertEqual(not_found, nestd_secrets:get("sep-enc")),
    ok = nestd_secrets:delete("sep-enc"),
    ok.

secrets_concurrent() ->
    %% Concurrent distinct puts: all land.
    Puts = parallel(100,
                    fun(I) ->
                        nestd_secrets:put(
                          "sep-conc-" ++ integer_to_list(I),
                          <<"cv-", (integer_to_binary(I))/binary>>)
                    end),
    ?assertEqual(100, count({ok, 1}, Puts)),
    [?assertEqual({ok, <<"cv-", (integer_to_binary(I))/binary>>, 1},
                  nestd_secrets:get("sep-conc-" ++ integer_to_list(I)))
     || I <- lists:seq(1, 100)],
    %% Concurrent rotations of one secret: versions are a
    %% contiguous unique sequence, current is one of the values.
    {ok, 1} = nestd_secrets:put("sep-rotate-hot", <<"r0">>),
    Rotates = parallel(50,
                       fun(I) ->
                           nestd_secrets:rotate(
                             "sep-rotate-hot",
                             <<"r", (integer_to_binary(I))/binary>>)
                       end),
    Versions = lists:sort([V || {ok, V} <- Rotates]),
    ?assertEqual(lists:seq(2, 51), Versions),
    {ok, Current, 51} = nestd_secrets:get("sep-rotate-hot"),
    ?assert(lists:member(Current,
                         [<<"r", (integer_to_binary(I))/binary>>
                          || I <- lists:seq(1, 50)])),
    ?assertEqual(current,
                 nestd_secrets:verify("sep-rotate-hot", Current)),
    ok.

legacy_cipher(KeyMat, Value) ->
    Key = crypto:hash(sha256, KeyMat),
    IV = crypto:strong_rand_bytes(12),
    {Cipher, Tag} = crypto:crypto_one_time_aead(
                      aes_256_gcm, Key, IV, Value,
                      <<"nestd-secret">>, 16, true),
    {aes_gcm, IV, Tag, Cipher}.

insert_secret_entry(Name, Entry) ->
    {Ver, M} = case nestd_store:get("secrets/state") of
                   {ok, V, Map} -> {V, Map};
                   not_found -> {none, #{}}
               end,
    {ok, _} = nestd_store:put_cas("secrets/state",
                                  M#{Name => Entry}, Ver),
    ok.

secrets_migrate_corrupt(Ctx) ->
    KeyMat = <<"sep-c-secret-key-material">>,
    application:set_env(nestd, secret_store_key, KeyMat),
    os:unsetenv("NESTD_SECRET_KEY"),
    %% Legacy-AAD current+previous migrate on read and via sweep.
    Prev = #{value => legacy_cipher(KeyMat, <<"old-val">>),
             version => 2, previous => none, encrypted => true,
             rotated_at_ms => 0},
    Legacy = legacy_cipher(KeyMat, <<"cur-val">>),
    ok = insert_secret_entry(
           "sep-legacy",
           #{value => Legacy, version => 3, previous => Prev,
             encrypted => true, rotated_at_ms => 0}),
    ?assert(maps:get(legacy_aad, nestd_secrets:diagnose()) >= 2),
    ?assertEqual({ok, <<"cur-val">>, 3}, nestd_secrets:get("sep-legacy")),
    ?assertEqual({ok, <<"old-val">>, 2},
                 nestd_secrets:get_previous("sep-legacy")),
    ?assertEqual(0, maps:get(legacy_aad, nestd_secrets:diagnose())),
    %% Migrated ciphertext is name+version bound: copying it to
    %% another secret no longer decrypts.
    {ok, _V, State} = nestd_store:get("secrets/state"),
    Migrated = maps:get("sep-legacy", State),
    ok = insert_secret_entry("sep-copied",
                             Migrated#{previous := none}),
    ?assertEqual({error, decrypt_failed},
                 nestd_secrets:get("sep-copied")),
    ok = nestd_secrets:delete("sep-copied"),
    %% Sweep migrates fresh legacy entries; second sweep no-op.
    [ok = insert_secret_entry(
            "sep-legacy-" ++ integer_to_list(I),
            #{value => legacy_cipher(KeyMat, <<"lv">>),
              version => 1, previous => none, encrypted => true,
              rotated_at_ms => 0})
     || I <- lists:seq(1, 10)],
    {ok, MigratedN} = nestd_secrets:migrate_legacy(),
    ?assert(MigratedN >= 10),
    ?assertEqual({ok, 0}, nestd_secrets:migrate_legacy()),
    [?assertEqual({ok, <<"lv">>, 1},
                  nestd_secrets:get("sep-legacy-" ++
                                    integer_to_list(I)))
     || I <- lists:seq(1, 10)],
    %% Corrupt entries are typed and never overwritten by put.
    ok = insert_secret_entry(
           "sep-corrupt-entry",
           #{value => {bogus, 1, 2}, version => 1, previous => none,
             encrypted => true, rotated_at_ms => 0}),
    ?assertMatch({error, _}, nestd_secrets:get("sep-corrupt-entry")),
    ?assertMatch({error, _},
                 nestd_secrets:verify("sep-corrupt-entry", <<"x">>)),
    ok = insert_secret_entry("sep-corrupt-shape", not_a_map),
    ?assertMatch({error, _}, nestd_secrets:get("sep-corrupt-shape")),
    ?assertMatch({error, _}, nestd_secrets:list()),
    ok = nestd_secrets:delete("sep-corrupt-shape"),
    %% Corrupt state record (wrong shape, then garbage bytes):
    %% every API is a typed error, nothing crashes, and the
    %% corrupt bytes are left untouched for forensics.
    {ok, _} = nestd_store:put("secrets/state", not_a_map),
    [?assertMatch({error, _}, R)
     || R <- [nestd_secrets:get("sep-legacy"),
              nestd_secrets:put("sep-new", <<"x">>),
              nestd_secrets:rotate("sep-legacy", <<"x">>),
              nestd_secrets:delete("sep-legacy"),
              nestd_secrets:list(),
              nestd_secrets:diagnose(),
              nestd_secrets:migrate_legacy()]],
    StatePath = filename:join([maps:get(store, Ctx),
                               "secrets", "state"]),
    ok = file:write_file(StatePath, <<"garbage-state-bytes">>),
    [?assertMatch({error, _}, R)
     || R <- [nestd_secrets:get("sep-legacy"),
              nestd_secrets:put("sep-new", <<"x">>),
              nestd_secrets:list()]],
    ?assertEqual({ok, <<"garbage-state-bytes">>},
                 file:read_file(StatePath)),
    ok.
