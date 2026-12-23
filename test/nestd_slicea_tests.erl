%% Slice A: queue delivery tokens, legacy secret AAD
%% migration, TLS termination wiring, RBAC roles.
-module(nestd_slicea_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertMatch(Pat, Expr), (fun() -> case (Expr) of Pat -> ok; Other -> error({assertMatch, ?LINE, Other}) end end)()).

-define(DATA, "sa-data-token-0123456789abcdef").
-define(OPER, "sa-operator-token-0123456789ab").
-define(ADMIN, "sa-admin-token-0123456789abcdef").
-define(SECRET, "sa-operator-secret-0123456789").

run() ->
    Dir = "/tmp/nestd-slicea-test-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    application:set_env(nestd, http_port, 0, [{persistent,true}]),
    application:set_env(nestd, ws_port, 0, [{persistent,true}]),
    application:set_env(nestd, data_auth, true, [{persistent,true}]),
    application:set_env(nestd, node_id, "sa-node", [{persistent,true}]),
    [application:unset_env(nestd, K) ||
        K <- [tls_port, tls_cert_file, tls_key_file,
              operator_token, admin_token, data_token,
              secret_store_key]],
    os:putenv("NESTD_OPERATOR_SECRET", ?SECRET),
    os:putenv("NESTD_DATA_TOKEN", ?DATA),
    os:putenv("NESTD_OPERATOR_TOKEN", ?OPER),
    os:putenv("NESTD_ADMIN_TOKEN", ?ADMIN),
    [os:unsetenv(E) || E <- ["NESTD_CONFIG", "NESTD_SECRET_KEY",
                             "NESTD_TLS_PORT", "NESTD_TLS_CERT_FILE",
                             "NESTD_TLS_KEY_FILE"]],
    _ = application:stop(nestd), timer:sleep(200),
    {ok, _} = application:ensure_all_started(nestd),
    {ok, _} = application:ensure_all_started(inets),
    Tests = [queue_token_core, queue_token_http_cli,
             secrets_legacy_migration, rbac_http, rbac_config,
             tls_termination],
    [begin io:format("slicea ~p~n", [T]), ok = ?MODULE:T() end
     || T <- Tests],
    cleanup_env(),
    io:format("slicea: ~p tests pass~n", [length(Tests)]), ok.

cleanup_env() ->
    _ = application:stop(nestd),
    [os:unsetenv(E) || E <- ["NESTD_OPERATOR_SECRET",
                             "NESTD_DATA_TOKEN",
                             "NESTD_OPERATOR_TOKEN",
                             "NESTD_ADMIN_TOKEN",
                             "NESTD_TLS_PORT", "NESTD_TLS_CERT_FILE",
                             "NESTD_TLS_KEY_FILE"]],
    [application:unset_env(nestd, K) ||
        K <- [tls_port, tls_cert_file, tls_key_file,
              operator_token, admin_token, data_token]],
    ok.

req(Method, Path, Hdrs, Body) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "" ++ Path,
    R = case Method of
            get -> {Url, Hdrs};
            _ -> {Url, Hdrs, "application/json", Body} end,
    {ok, {{_, Code, _}, _, Resp}} = httpc:request(Method, R, [], []),
    {Code, Resp}.
bearer(T) -> [{"Authorization", "Bearer " ++ T}].

%% ---- queue delivery token ----------------------------------
queue_token_core() ->
    Q = "sa-q1",
    {ok, Id} = nestd_queue:push(Q, <<"job">>),
    {ok, OtherId} = nestd_queue:push("sa-q2", <<"other">>),
    {ok, OtherId, _, ForeignTok} = nestd_queue:pull("sa-q2"),
    {ok, Id, <<"job">>, Tok} = nestd_queue:pull(Q),
    ?assert(is_binary(Tok) andalso byte_size(Tok) =:= 32),
    %% tokenless legacy forms + foreign/wrong tokens rejected,
    %% item untouched.
    ?assertEqual({error, delivery_token_required},
                 nestd_queue:ack(Q, Id)),
    ?assertEqual({error, delivery_token_required},
                 nestd_queue:nack(Q, Id)),
    ?assertEqual({error, invalid_delivery_token},
                 nestd_queue:ack(Q, Id, ForeignTok)),
    ?assertEqual({error, invalid_delivery_token},
                 nestd_queue:nack(Q, Id, <<"0">>)),
    ?assertEqual({error, unknown},
                 nestd_queue:ack(Q, 999999, Tok)),
    ?assertEqual(#{ready => 0, inflight => 1, dlq => 0},
                 nestd_queue:depth(Q)),
    %% nack spends the token; redelivery rotates it; the stale
    %% token can neither ack nor nack the new delivery.
    ok = nestd_queue:nack(Q, Id, Tok),
    ?assertEqual({error, invalid_delivery_token},
                 nestd_queue:ack(Q, Id, Tok)),
    {ok, Id, _, Tok2} = nestd_queue:pull(Q),
    ?assert(Tok2 =/= Tok),
    ?assertEqual({error, invalid_delivery_token},
                 nestd_queue:ack(Q, Id, Tok)),
    ?assertEqual({error, invalid_delivery_token},
                 nestd_queue:nack(Q, Id, Tok)),
    ok = nestd_queue:ack(Q, Id, Tok2),
    ?assertEqual(empty, nestd_queue:pull(Q)),
    %% visibility expiry: ack with last token before redelivery
    %% still wins; after redelivery the old token is stale.
    {ok, E1} = nestd_queue:push(Q, <<"exp1">>),
    {ok, E1, _, ET1} = nestd_queue:pull(Q, 30),
    timer:sleep(70),
    ok = nestd_queue:ack(Q, E1, ET1),
    {ok, E2} = nestd_queue:push(Q, <<"exp2">>),
    {ok, E2, _, ET2} = nestd_queue:pull(Q, 30),
    timer:sleep(70),
    {ok, E2, _, ET3} = nestd_queue:pull(Q),
    ?assertEqual({error, invalid_delivery_token},
                 nestd_queue:ack(Q, E2, ET2)),
    ok = nestd_queue:ack(Q, E2, ET3),
    %% batch: id-only rejected; one bad token acks nothing.
    {ok, _} = nestd_queue:push_batch(Q, [<<"b1">>, <<"b2">>]),
    {ok, Batch} = nestd_queue:pull_batch(Q, 2),
    ?assertEqual({error, delivery_token_required},
                 nestd_queue:ack_batch(Q, [I || {I, _, _} <- Batch])),
    [{B1, _, BT1}, {B2, _, BT2}] = Batch,
    ?assertMatch({error, {invalid_delivery_token, [B2]}},
                 nestd_queue:ack_batch(Q, [{B1, BT1},
                                           {B2, <<"bad">>}])),
    ?assertEqual(2, maps:get(inflight, nestd_queue:depth(Q))),
    ok = nestd_queue:ack_batch(Q, [{B1, BT1}, {B2, BT2}]),
    ?assertEqual(empty, nestd_queue:pull(Q)),
    ok = nestd_queue:ack("sa-q2", OtherId, ForeignTok),
    ok.

queue_token_http_cli() ->
    {200, _} = req(post, "/queue/sa-http/push", bearer(?DATA),
                   "{\"message\":\"hj\"}"),
    {200, Pull} = req(post, "/queue/sa-http/pull", bearer(?DATA), "{}"),
    #{<<"id">> := Id, <<"delivery_token">> := Tok} =
        nestd_json:decode(list_to_binary(Pull)),
    Body = fun(T) -> "{\"id\":" ++ integer_to_list(Id) ++
                     ",\"delivery_token\":\"" ++ T ++ "\"}" end,
    %% missing token 400, wrong token 409, correct 200.
    {400, _} = req(post, "/queue/sa-http/ack", bearer(?DATA),
                   "{\"id\":" ++ integer_to_list(Id) ++ "}"),
    {409, _} = req(post, "/queue/sa-http/ack", bearer(?DATA),
                   Body("00000000000000000000000000000000")),
    {404, _} = req(post, "/queue/sa-http/ack", bearer(?DATA),
                   "{\"id\":999999,\"delivery_token\":\"" ++
                   binary_to_list(Tok) ++ "\"}"),
    {200, _} = req(post, "/queue/sa-http/nack", bearer(?DATA),
                   Body(binary_to_list(Tok))),
    %% stale token after nack+repull over HTTP.
    {200, Pull2} = req(post, "/queue/sa-http/pull", bearer(?DATA), "{}"),
    #{<<"delivery_token">> := Tok2} =
        nestd_json:decode(list_to_binary(Pull2)),
    {409, _} = req(post, "/queue/sa-http/ack", bearer(?DATA),
                   Body(binary_to_list(Tok))),
    {200, _} = req(post, "/queue/sa-http/ack", bearer(?DATA),
                   Body(binary_to_list(Tok2))),
    %% CLI: pull surfaces the token; tokenless ack is a typed
    %% error; ack with the token works.
    {ok, _} = nestd_queue:push("sa-cli", <<"cj">>),
    {ok, {CId, <<"cj">>, CTok}} =
        nestd_cli:dispatch(["queue", "pull", "sa-cli"]),
    ?assertEqual({error, delivery_token_required},
                 nestd_cli:dispatch(["queue", "ack", "sa-cli",
                                     integer_to_list(CId)])),
    ?assertMatch({error, invalid_delivery_token},
                 nestd_cli:dispatch(["queue", "ack", "sa-cli",
                                     integer_to_list(CId), "bad"])),
    ?assertEqual({ok, ok},
                 nestd_cli:dispatch(["queue", "ack", "sa-cli",
                                     integer_to_list(CId),
                                     binary_to_list(CTok)])),
    ok.

%% ---- legacy secret AAD migration ---------------------------
legacy_cipher(KeyMat, Value) ->
    Key = crypto:hash(sha256, KeyMat),
    IV = crypto:strong_rand_bytes(12),
    {Cipher, Tag} = crypto:crypto_one_time_aead(
                      aes_256_gcm, Key, IV, Value,
                      <<"nestd-secret">>, 16, true),
    {aes_gcm, IV, Tag, Cipher}.
insert_secret(Name, Entry) ->
    {Ver, M} = case nestd_store:get("secrets/state") of
                   {ok, V, Map} -> {V, Map};
                   not_found -> {none, #{}}
               end,
    {ok, _} = nestd_store:put_cas("secrets/state",
                                  M#{Name => Entry}, Ver),
    ok.
stored_entry(Name) ->
    {ok, _V, M} = nestd_store:get("secrets/state"),
    maps:get(Name, M).

secrets_legacy_migration() ->
    KeyMat = <<"sa-secret-key-material">>,
    application:set_env(nestd, secret_store_key, KeyMat),
    Prev = #{value => legacy_cipher(KeyMat, <<"old-val">>),
             version => 2, previous => none, encrypted => true,
             rotated_at_ms => 0},
    Legacy = legacy_cipher(KeyMat, <<"cur-val">>),
    ok = insert_secret("sa-legacy",
                       #{value => Legacy, version => 3,
                         previous => Prev, encrypted => true,
                         rotated_at_ms => 0}),
    ?assert(maps:get(legacy_aad, nestd_secrets:diagnose()) >= 2),
    %% Readable, and the read re-encrypts current+previous
    %% under bound AAD (ciphertext changes, version/value same).
    ?assertEqual({ok, <<"cur-val">>, 3}, nestd_secrets:get("sa-legacy")),
    E1 = stored_entry("sa-legacy"),
    ?assert(maps:get(value, E1) =/= Legacy),
    ?assertEqual(3, maps:get(version, E1)),
    ?assertEqual({ok, <<"old-val">>, 2},
                 nestd_secrets:get_previous("sa-legacy")),
    ?assertEqual(current, nestd_secrets:verify("sa-legacy",
                                               <<"cur-val">>)),
    ?assertEqual(previous, nestd_secrets:verify("sa-legacy",
                                                <<"old-val">>)),
    %% Migrated ciphertext is name-bound: copying it to another
    %% secret no longer decrypts.
    ok = insert_secret("sa-other",
                       E1#{previous := none}),
    ?assertEqual({error, decrypt_failed}, nestd_secrets:get("sa-other")),
    ok = nestd_secrets:delete("sa-other"),
    %% Sweep: fresh legacy entry migrates via migrate_legacy/0,
    %% second sweep is a no-op.
    ok = insert_secret("sa-legacy2",
                       #{value => legacy_cipher(KeyMat, <<"v2">>),
                         version => 1, previous => none,
                         encrypted => true, rotated_at_ms => 0}),
    {ok, N} = nestd_secrets:migrate_legacy(),
    ?assert(N >= 1),
    ?assertEqual({ok, 0}, nestd_secrets:migrate_legacy()),
    ?assertEqual({ok, <<"v2">>, 1}, nestd_secrets:get("sa-legacy2")),
    ?assertEqual(0, maps:get(legacy_aad, nestd_secrets:diagnose())),
    application:unset_env(nestd, secret_store_key),
    ok.

%% ---- RBAC ---------------------------------------------------
rbac_http() ->
    %% data: data routes only.
    {200, _} = req(post, "/cell/agent/sa1/message", bearer(?DATA),
                   "{\"message\":\"hi\"}"),
    {403, _} = req(get, "/metrics", bearer(?DATA), ""),
    {403, _} = req(get, "/fleet/owner/agent/sa1", bearer(?DATA), ""),
    {403, _} = req(get, "/deploy/current", bearer(?DATA), ""),
    {403, _} = req(get, "/operator/status", bearer(?DATA), ""),
    {403, _} = req(post, "/operator/cli", bearer(?DATA),
                   "{\"args\":[\"version\"]}"),
    %% operator: + metrics/fleet/deploy/operator, non-destructive
    %% CLI only.
    {200, _} = req(post, "/cell/agent/sa1/message", bearer(?OPER),
                   "{\"message\":\"hi\"}"),
    {200, _} = req(get, "/metrics", bearer(?OPER), ""),
    {200, _} = req(get, "/deploy/current", bearer(?OPER), ""),
    {FleetCode, _} = req(get, "/fleet/owner/agent/sa1",
                         bearer(?OPER), ""),
    ?assert(FleetCode =/= 403),
    {200, Status} = req(get, "/operator/status", bearer(?OPER), ""),
    ?assert(binary:match(list_to_binary(Status),
                         <<"\"role\":\"operator\"">>) =/= nomatch),
    {200, _} = req(post, "/operator/cli", bearer(?OPER),
                   "{\"args\":[\"version\"]}"),
    {403, _} = req(post, "/operator/cli", bearer(?OPER),
                   "{\"args\":[\"backup\",\"/tmp/sa-x.snap\"]}"),
    {403, _} = req(post, "/operator/cli", bearer(?OPER),
                   "{\"args\":[\"cell\",\"delete\",\"agent\",\"sa1\"]}"),
    {403, _} = req(post, "/operator/cli", bearer(?OPER),
                   "{\"args\":[\"deploy\",\"rollback\"]}"),
    %% admin: everything incl. destructive CLI.
    {200, _} = req(get, "/metrics", bearer(?ADMIN), ""),
    {200, _} = req(post, "/cell/agent/sa1/message", bearer(?ADMIN),
                   "{\"message\":\"hi\"}"),
    Snap = "/tmp/nestd-sa-backup-" ++ os:getpid() ++ ".snap",
    {200, Backup} = req(post, "/operator/cli", bearer(?ADMIN),
                        "{\"args\":[\"backup\",\"" ++ Snap ++ "\"]}"),
    ?assert(binary:match(list_to_binary(Backup),
                         <<"\"ok\":true">>) =/= nomatch),
    file:delete(Snap),
    %% missing/wrong credential 401; operator secret Bearer on
    %% data routes still 401 (separation kept).
    {401, _} = req(get, "/metrics", [], ""),
    {401, _} = req(get, "/metrics", bearer("wrong-token-0123456789"), ""),
    {401, _} = req(post, "/cell/agent/sa1/message", bearer(?SECRET),
                   "{\"message\":\"hi\"}"),
    %% HMAC: admin token signs data routes; data token signing
    %% operator routes is 403; legacy operator secret HMAC is
    %% admin-equivalent on operator CLI.
    {200, _} = req(post, "/cell/agent/sa2/message",
                   hmac_hdr(<< ?ADMIN >>, <<"POST">>,
                            <<"/cell/agent/sa2/message">>,
                            <<"{\"message\":\"hi\"}">>, <<"sa-n1">>),
                   "{\"message\":\"hi\"}"),
    {403, _} = req(post, "/operator/cli",
                   hmac_hdr(<< ?DATA >>, <<"POST">>,
                            <<"/operator/cli">>,
                            <<"{\"args\":[\"version\"]}">>, <<"sa-n2">>),
                   "{\"args\":[\"version\"]}"),
    {200, _} = req(post, "/operator/cli",
                   hmac_hdr(<< ?SECRET >>, <<"POST">>,
                            <<"/operator/cli">>,
                            <<"{\"args\":[\"version\"]}">>, <<"sa-n3">>),
                   "{\"args\":[\"version\"]}"),
    ok.
hmac_hdr(Secret, Method, Path, Body, Nonce) ->
    Ts = erlang:system_time(second),
    Sig = nestd_auth:sign(Secret, Method, Path, Body, Ts, Nonce,
                          nestd_auth:audience()),
    [{"x-nestd-ts", integer_to_list(Ts)},
     {"x-nestd-nonce", binary_to_list(Nonce)},
     {"x-nestd-signature", binary_to_list(Sig)}].

rbac_config() ->
    %% Boot validation: short or colliding role tokens fail.
    os:putenv("NESTD_OPERATOR_TOKEN", "short"),
    ?assertMatch({error, {secret_too_short, operator_token, _}},
                 nestd_auth:validate_boot()),
    os:putenv("NESTD_OPERATOR_TOKEN", ?OPER),
    os:putenv("NESTD_ADMIN_TOKEN", ?DATA),
    ?assertMatch({error, {credentials_must_differ, _, _}},
                 nestd_auth:validate_boot()),
    os:putenv("NESTD_ADMIN_TOKEN", ?ADMIN),
    ?assertEqual(ok, nestd_auth:validate_boot()),
    %% Config file keys are known and applied.
    Cfg = "/tmp/nestd-sa-" ++ os:getpid() ++ ".yml",
    ok = file:write_file(Cfg,
                         "operator_token: cfg-operator-token-012345\n"
                         "admin_token: cfg-admin-token-0123456789\n"),
    os:putenv("NESTD_CONFIG", Cfg),
    %% env tokens win over config; unset them to see cfg apply.
    os:unsetenv("NESTD_OPERATOR_TOKEN"),
    os:unsetenv("NESTD_ADMIN_TOKEN"),
    ok = nestd_app:apply_env_config(),
    ?assertEqual(<<"cfg-operator-token-012345">>,
                 nestd_auth:operator_token()),
    ?assertEqual(<<"cfg-admin-token-0123456789">>,
                 nestd_auth:admin_token()),
    os:unsetenv("NESTD_CONFIG"),
    os:putenv("NESTD_OPERATOR_TOKEN", ?OPER),
    os:putenv("NESTD_ADMIN_TOKEN", ?ADMIN),
    ok.

%% ---- TLS termination ---------------------------------------
tls_termination() ->
    Dir = "/tmp/nestd-sa-tls-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    case nestd_tls:generate_self_signed(Dir) of
        {error, openssl_not_found} -> ok;
        {ok, #{cert := Cert, key := Key}} ->
            tls_partial_config(Cert),
            tls_via_app_env(Cert, Key),
            tls_via_boot_env(Cert, Key)
    end,
    ok.
tls_partial_config(_Cert) ->
    application:set_env(nestd, tls_port, 0),
    ?assertMatch({error, {tls_config_incomplete, tls_cert_file}},
                 nestd_tls:validate_config()),
    application:unset_env(nestd, tls_port),
    ?assertEqual(disabled, nestd_tls:config()),
    ?assertEqual(ok, nestd_tls:validate_config()),
    ok.
tls_via_app_env(Cert, Key) ->
    application:set_env(nestd, tls_port, 0),
    application:set_env(nestd, tls_cert_file, Cert),
    application:set_env(nestd, tls_key_file, Key),
    ?assertEqual(ok, nestd_tls:validate_config()),
    {ok, Pid} = nestd_tls:start_link(),
    Port = nestd_tls:port(),
    ?assert(Port > 0),
    {200, Health} = https(Port, "GET", "/health", [], <<>>),
    ?assert(binary:match(Health, <<"\"status\":\"ok\"">>) =/= nomatch),
    %% Full API over TLS: queue push/pull/token-ack + RBAC.
    Auth = [{"Authorization", "Bearer " ++ ?DATA}],
    {200, _} = https(Port, "POST", "/queue/sa-tls/push", Auth,
                     <<"{\"message\":\"tj\"}">>),
    {200, Pull} = https(Port, "POST", "/queue/sa-tls/pull", Auth,
                        <<"{}">>),
    #{<<"id">> := Id, <<"delivery_token">> := Tok} =
        nestd_json:decode(Pull),
    Ack = fun(T) -> iolist_to_binary(
                      ["{\"id\":", integer_to_binary(Id),
                       ",\"delivery_token\":\"", T, "\"}"]) end,
    {409, _} = https(Port, "POST", "/queue/sa-tls/ack", Auth,
                     Ack(<<"00000000000000000000000000000000">>)),
    {200, _} = https(Port, "POST", "/queue/sa-tls/ack", Auth, Ack(Tok)),
    {403, _} = https(Port, "GET", "/metrics", Auth, <<>>),
    {200, _} = https(Port, "GET", "/metrics",
                     [{"Authorization", "Bearer " ++ ?OPER}], <<>>),
    ok = nestd_tls:stop(Pid),
    [application:unset_env(nestd, K) ||
        K <- [tls_port, tls_cert_file, tls_key_file]],
    ok.
tls_via_boot_env(Cert, Key) ->
    %% App boot with NESTD_TLS_* env starts the listener under
    %% the supervisor; partial env config fails boot closed.
    _ = application:stop(nestd), timer:sleep(200),
    os:putenv("NESTD_TLS_PORT", "0"),
    ?assertMatch({error, _}, application:ensure_all_started(nestd)),
    _ = application:stop(nestd), timer:sleep(200),
    os:putenv("NESTD_TLS_CERT_FILE", Cert),
    os:putenv("NESTD_TLS_KEY_FILE", Key),
    {ok, _} = application:ensure_all_started(nestd),
    ?assert(whereis(nestd_tls) =/= undefined),
    Port = nestd_tls:port(),
    {200, _} = https(Port, "GET", "/health", [], <<>>),
    [os:unsetenv(E) || E <- ["NESTD_TLS_PORT", "NESTD_TLS_CERT_FILE",
                             "NESTD_TLS_KEY_FILE"]],
    ok.
https(Port, Method, Path, Hdrs, Body) ->
    {ok, _} = application:ensure_all_started(ssl),
    {ok, Sock} = ssl:connect("127.0.0.1", Port,
                             [binary, {active, false},
                              {verify, verify_none}], 5000),
    HdrBin = iolist_to_binary(
               [[K, ": ", V, "\r\n"] || {K, V} <- Hdrs]),
    ok = ssl:send(Sock, [Method, " ", Path, " HTTP/1.1\r\n"
                         "Host: 127.0.0.1\r\n", HdrBin,
                         "Content-Type: application/json\r\n"
                         "Content-Length: ",
                         integer_to_binary(byte_size(Body)),
                         "\r\nConnection: close\r\n\r\n", Body]),
    Resp = https_recv(Sock, <<>>),
    ssl:close(Sock),
    [Head, RespBody] = binary:split(Resp, <<"\r\n\r\n">>),
    [_, CodeBin | _] = binary:split(Head, <<" ">>, [global]),
    {binary_to_integer(CodeBin), RespBody}.
https_recv(Sock, Acc) ->
    case ssl:recv(Sock, 0, 5000) of
        {ok, D} -> https_recv(Sock, <<Acc/binary, D/binary>>);
        _ -> Acc
    end.
