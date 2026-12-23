%% v1.2.1 deep-audit regressions: one test per finding group
%% (A1-A8, B1-B22, C/D/M spot checks). Run by make test.
-module(nestd_v11_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertMatch(Pat, Expr), (fun() -> case (Expr) of Pat -> ok; Other -> error({assertMatch, ?LINE, Other}) end end)()).

run() ->
    Dir = "/tmp/nestd-v11-test-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    application:set_env(nestd, http_port, 0, [{persistent,true}]),
    application:set_env(nestd, ws_port, 0, [{persistent,true}]),
    application:set_env(nestd, data_auth, true, [{persistent,true}]),
    application:set_env(nestd, node_id, "v11-node", [{persistent,true}]),
    os:putenv("NESTD_OPERATOR_SECRET", "v11-operator-secret-0123456789"),
    os:putenv("NESTD_DATA_TOKEN", "v11-data-token-0123456789abcdef"),
    os:unsetenv("NESTD_CONFIG"),
    _ = application:stop(nestd), timer:sleep(200),
    {ok, _} = application:ensure_all_started(nestd),
    {ok, _} = application:ensure_all_started(inets),
    Tests = [a1_data_token_separate, a1_operator_path_restricted,
             a2_fake_backend_gate, a3_container_hardening,
             a4_secret_boot_and_config, a5_ws_mask_frag_segment,
             a6_egress, a7_fence_409_verify, a8_secrets,
             b1_ownership_wired, b2_b3_store, b4_b5_guarded_watermark,
             b6_sql, b7_queue, b9_b10_waker_alarm, b16_sqlite,
             b17_b18_kv, b19_deploy, b20_backup, b21_s3,
             b22_gate, m_http_json_assets],
    [begin io:format("v11 ~p~n", [T]), ok = ?MODULE:T() end || T <- Tests],
    io:format("v11: ~p tests pass~n", [length(Tests)]), ok.

req(Method, Path, Hdrs, Body) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "" ++ Path,
    R = case Method of
            get -> {Url, Hdrs};
            _ -> {Url, Hdrs, "application/json", Body} end,
    {ok, {{_, Code, _}, _, Resp}} = httpc:request(Method, R, [], []),
    {Code, Resp}.
data_hdr() -> [{"Authorization", "Bearer v11-data-token-0123456789abcdef"}].
oper_hdr() -> [{"Authorization", "Bearer v11-operator-secret-0123456789"}].
raw(Payload) ->
    {ok, S} = gen_tcp:connect("127.0.0.1", nestd_http:port(), [binary, {active, false}]),
    ok = gen_tcp:send(S, Payload),
    Resp = recv_all(S, <<>>),
    gen_tcp:close(S), Resp.
recv_all(S, Acc) ->
    case gen_tcp:recv(S, 0, 3000) of
        {ok, D} -> recv_all(S, <<Acc/binary, D/binary>>);
        _ -> Acc
    end.

a1_data_token_separate() ->
    %% Operator secret no longer works on data routes; data token does.
    {401, _} = req(post, "/cell/agent/a1/message", oper_hdr(),
                   "{\"message\":\"hi\"}"),
    {200, _} = req(post, "/cell/agent/a1/message", data_hdr(),
                   "{\"message\":\"hi\"}"),
    %% Data token cannot sign operator requests.
    Body = <<"{\"args\":[\"version\"]}">>,
    Ts = erlang:system_time(second),
    Nonce = <<"v11-nonce-1">>,
    Sig = nestd_auth:sign(<<"v11-data-token-0123456789abcdef">>,
                          <<"POST">>, <<"/operator/cli">>, Body, Ts, Nonce,
                          nestd_auth:audience()),
    Hdrs = [{"x-nestd-ts", integer_to_list(Ts)},
            {"x-nestd-nonce", binary_to_list(Nonce)},
            {"x-nestd-signature", binary_to_list(Sig)}],
    %% Valid data credential, insufficient role: 403 (RBAC),
    %% still no reason oracle in the body.
    {403, Resp} = req(post, "/operator/cli", Hdrs, Body),
    ?assertEqual(nomatch, string:find(Resp, "bad_signature")),
    ok.

a1_operator_path_restricted() ->
    %% Fallback mode (no data token): operator path args restricted.
    os:unsetenv("NESTD_DATA_TOKEN"),
    application:unset_env(nestd, data_token),
    {error, Err} = nestd_cli:operator_dispatch(
                     ["backup", "/tmp/outside-store.snap"]),
    ?assert(binary:match(Err, <<"path_outside_store_dir">>) =/= nomatch),
    os:putenv("NESTD_DATA_TOKEN", "v11-data-token-0123456789abcdef"),
    ok.

a2_fake_backend_gate() ->
    os:unsetenv("NESTD_ALLOW_FAKE"),
    ?assertMatch({error, {fake_backend_disabled, _}},
                 nestd_container:validate_config(#{backend => fake})),
    os:putenv("NESTD_ALLOW_FAKE", "1"),
    ?assertEqual(ok, nestd_container:validate_config(#{backend => fake})),
    ?assertMatch({error, {unsupported_backend, _}},
                 nestd_container:validate_config(#{backend => bogus})),
    ok.

a3_container_hardening() ->
    ?assertMatch({error, {operator_opts_required, _}},
                 nestd_container:validate_config(
                   #{backend => docker, binds => ["/:/host"]})),
    ?assertMatch({error, {operator_opts_required, _}},
                 nestd_container:validate_config(
                   #{backend => docker, network_mode => "host"})),
    ?assertMatch({error, {operator_opts_required, _}},
                 nestd_container:validate_config(
                   #{backend => docker, cap_add => ["SYS_ADMIN"]})),
    ?assertEqual(ok, nestd_container:validate_config(
                       #{backend => docker, operator => true,
                         binds => ["/tmp:/tmp"]})),
    Hard = nestd_container:hardened_config(
             #{vcpu => 2, mem_mib => 256, ports => [{18080, 8080}]}),
    ?assertEqual("none", maps:get(network_mode, Hard)),
    ?assertEqual(["ALL"], maps:get(cap_drop, Hard)),
    ?assertEqual(268435456, maps:get(memory_bytes, Hard)),
    ?assertEqual(2000000000, maps:get(nano_cpus, Hard)),
    [Port] = maps:get(ports, Hard),
    ?assertEqual("127.0.0.1", maps:get(host_ip, Port)),
    {ok, {none, Body}} = nestd_docker:build_create_body(
                           #{image => <<"alpine">>}),
    Host = maps:get(<<"HostConfig">>, Body),
    ?assertEqual(<<"none">>, maps:get(<<"NetworkMode">>, Host)),
    ?assertEqual([<<"ALL">>], maps:get(<<"CapDrop">>, Host)),
    ?assertEqual([<<"no-new-privileges:true">>],
                 maps:get(<<"SecurityOpt">>, Host)),
    ?assert(maps:get(<<"PidsLimit">>, Host) > 0),
    %% nft allow strict IP:port
    Rules = nestd_container:firewall_rules(
              #{allow => [<<"evil.example:443">>,
                          <<"8.8.8.8:443; drop">>,
                          <<"8.8.4.4:443">>]}),
    Text = iolist_to_binary(lists:join(<<"\n">>, Rules)),
    ?assertEqual(nomatch, binary:match(Text, <<"evil">>)),
    ?assert(binary:match(Text, <<"8.8.4.4">>) =/= nomatch),
    ok.

a4_secret_boot_and_config() ->
    os:putenv("NESTD_OPERATOR_SECRET", "short"),
    ?assertMatch({error, {secret_too_short, operator_secret, _}},
                 nestd_auth:validate_boot()),
    os:putenv("NESTD_OPERATOR_SECRET", "v11-operator-secret-0123456789"),
    os:putenv("NESTD_DATA_TOKEN", "v11-operator-secret-0123456789"),
    ?assertEqual({error, data_token_equals_operator_secret},
                 nestd_auth:validate_boot()),
    os:putenv("NESTD_DATA_TOKEN", "v11-data-token-0123456789abcdef"),
    ?assertEqual(ok, nestd_auth:validate_boot()),
    %% Unknown config key fails; known keys are applied.
    Bad = "/tmp/nestd-v11-bad-" ++ os:getpid() ++ ".yml",
    ok = file:write_file(Bad, "bogus_key: 1\n"),
    os:putenv("NESTD_CONFIG", Bad),
    ?assertMatch({error, {unknown_keys, ["bogus_key"]}},
                 nestd_app:apply_env_config()),
    Good = "/tmp/nestd-v11-good-" ++ os:getpid() ++ ".yml",
    ok = file:write_file(Good, "cell_history_cap: 42\n"
                               "secret_store_key: cfg-key-material\n"
                               "container_backend: podman\n"),
    os:putenv("NESTD_CONFIG", Good),
    ok = nestd_app:apply_env_config(),
    ?assertEqual(42, application:get_env(nestd, cell_history_cap, 0)),
    ?assertEqual(<<"cfg-key-material">>,
                 application:get_env(nestd, secret_store_key, none)),
    ?assertEqual(podman, application:get_env(nestd, container_backend, none)),
    os:unsetenv("NESTD_CONFIG"),
    application:unset_env(nestd, secret_store_key),
    application:set_env(nestd, container_backend, docker,
                        [{persistent, true}]),
    ok.

ws_handshake(Path, Extra) ->
    {ok, S} = gen_tcp:connect("127.0.0.1", nestd_ws:port(), [binary, {active, false}]),
    Key = base64:encode(crypto:strong_rand_bytes(16)),
    ok = gen_tcp:send(S, ["GET ", Path, " HTTP/1.1\r\nHost: 127.0.0.1:" ++ integer_to_list(nestd_ws:port()) ++ "\r\n",
        "Upgrade: websocket\r\nConnection: Upgrade\r\n",
        "Sec-WebSocket-Key: ", Key, "\r\n", Extra, "\r\n"]),
    R = case gen_tcp:recv(S, 0, 3000) of {ok, D} -> D; _ -> <<>> end,
    {S, R}.

a5_ws_mask_frag_segment() ->
    %% Bad segment refused even with valid token.
    {S0, R0} = ws_handshake(
                 "/ws/agent/%2e%2e?token=v11-data-token-0123456789abcdef", ""),
    ?assertEqual(nomatch, binary:match(R0, <<"101">>)),
    gen_tcp:close(S0),
    %% Header Bearer works; unmasked client frame closes.
    {S, R} = ws_handshake(
               "/ws/agent/a5",
               "Authorization: Bearer v11-data-token-0123456789abcdef\r\n"),
    ?assert(binary:match(R, <<"101">>) =/= nomatch),
    ok = gen_tcp:send(S, nestd_ws:text_frame(<<"hi">>)),
    timer:sleep(200),
    Closed = case gen_tcp:recv(S, 0, 2000) of
                 {ok, D} -> binary:match(D, <<16#88>>) =/= nomatch;
                 {error, closed} -> true;
                 _ -> false
             end,
    ?assert(Closed),
    gen_tcp:close(S),
    %% Fragment total > 1 MiB closes (masked, zero mask key).
    {S2, R2} = ws_handshake(
                 "/ws/agent/a5b?token=v11-data-token-0123456789abcdef", ""),
    ?assert(binary:match(R2, <<"101">>) =/= nomatch),
    Chunk = binary:copy(<<"x">>, 600000),
    Frag1 = <<16#01, 16#ff, 600000:64, 0,0,0,0, Chunk/binary>>,
    Frag2 = <<16#80, 16#ff, 600000:64, 0,0,0,0, Chunk/binary>>,
    ok = gen_tcp:send(S2, Frag1),
    ok = gen_tcp:send(S2, Frag2),
    timer:sleep(300),
    Closed2 = case gen_tcp:recv(S2, 0, 2000) of
                  {ok, D2} -> binary:match(D2, <<16#88>>) =/= nomatch;
                  {error, closed} -> true;
                  _ -> false
              end,
    ?assert(Closed2),
    gen_tcp:close(S2),
    ok.

a6_egress() ->
    Allow = nestd_egress:parse_allowlist("example.com:443"),
    ?assertEqual(ok, nestd_egress:allowed("example.com", 443, Allow)),
    Bad = ["100.64.1.1", "2130706433", "0x7f000001", "0177.0.0.1",
           "127.1", "::1", "fe80::1", "fd00::1", "169.254.169.254",
           "10.0.0.1", "172.31.0.1", "192.168.1.1", "%31%32%37.0.0.1",
           "metadata.google.internal", "foo.local"],
    [?assertEqual({error, private_range_denied},
                  nestd_egress:allowed(H, 443, [{H, 443}])) || H <- Bad],
    ?assertMatch({error, {scheme_not_allowed, "http"}},
                 nestd_egress:fetch("http://example.com/", Allow)),
    ?assertEqual({error, private_range_denied},
                 nestd_egress:fetch("https://127.0.0.1/", [{"127.0.0.1", 443}])),
    ok.

%% Tiny fake Docker unix-socket server for fence 409 verify.
a7_fence_409_verify() ->
    SockPath = "/tmp/nestd-v11-docker-" ++ os:getpid() ++ ".sock",
    file:delete(SockPath),
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false},
                                      {ifaddr, {local, SockPath}}]),
    Parent = self(),
    spawn(fun() -> fake_docker_loop(Listen, Parent) end),
    Result = nestd_docker:create_fence(
               #{name => <<"nestd-fence">>, internal => true,
                 subnet => <<"172.30.0.0/16">>},
               #{socket => SockPath}),
    ?assertMatch({error, {fence_conflict_mismatch, _}}, Result),
    gen_tcp:close(Listen),
    file:delete(SockPath),
    ok.
fake_docker_loop(Listen, Parent) ->
    case gen_tcp:accept(Listen, 5000) of
        {ok, S} ->
            Req = recv_http_req(S, <<>>),
            Resp = case binary:match(Req, <<"/networks/create">>) of
                       {_, _} ->
                           <<"HTTP/1.1 409 Conflict\r\nContent-Length: 2\r\n\r\n{}">>;
                       nomatch ->
                           Body = nestd_json:encode(
                                    #{<<"Id">> => <<"net1">>,
                                      <<"Internal">> => false,
                                      <<"Driver">> => <<"bridge">>,
                                      <<"IPAM">> => #{<<"Config">> => []}}),
                           iolist_to_binary(
                             ["HTTP/1.1 200 OK\r\nContent-Length: ",
                              integer_to_binary(byte_size(Body)),
                              "\r\n\r\n", Body])
                   end,
            gen_tcp:send(S, Resp),
            gen_tcp:close(S),
            fake_docker_loop(Listen, Parent);
        _ -> ok
    end.
recv_http_req(S, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Body] ->
            Len = case [L || L <- binary:split(Head, <<"\r\n">>, [global]),
                             binary:match(string:lowercase(L),
                                          <<"content-length:">>) =/= nomatch] of
                      [CL] -> binary_to_integer(
                                string:trim(
                                  lists:nth(2, binary:split(CL, <<":">>))));
                      [] -> 0
                  end,
            case byte_size(Body) >= Len of
                true -> Acc;
                false ->
                    case gen_tcp:recv(S, 0, 3000) of
                        {ok, D} -> recv_http_req(S, <<Acc/binary, D/binary>>);
                        _ -> Acc
                    end
            end;
        _ ->
            case gen_tcp:recv(S, 0, 3000) of
                {ok, D} -> recv_http_req(S, <<Acc/binary, D/binary>>);
                _ -> Acc
            end
    end.

a8_secrets() ->
    application:set_env(nestd, secret_store_key, <<>>),
    ?assertEqual({error, empty_secret_key},
                 nestd_secrets:put("v11a", <<"x">>)),
    application:unset_env(nestd, secret_store_key),
    os:unsetenv("NESTD_SECRET_KEY"),
    {ok, 1} = nestd_secrets:put("v11plain", <<"plainval">>),
    application:set_env(nestd, secret_store_key, <<"v11-key-material">>),
    ?assertEqual({error, plain_secret_refused_key_configured},
                 nestd_secrets:get("v11plain")),
    {ok, _} = nestd_secrets:put("v11a", <<"value-a">>),
    {ok, _} = nestd_secrets:put("v11b", <<"value-b">>),
    ?assertEqual({ok, <<"value-a">>, 1}, nestd_secrets:get("v11a")),
    %% AAD name+version: swapping ciphertexts fails typed.
    {ok, Ver, M} = nestd_store:get("secrets/state"),
    EA = maps:get("v11a", M), EB = maps:get("v11b", M),
    M2 = M#{"v11a" := EA#{value := maps:get(value, EB)}},
    {ok, _} = nestd_store:put_cas("secrets/state", M2, Ver),
    ?assertEqual({error, decrypt_failed}, nestd_secrets:get("v11a")),
    Diag = nestd_secrets:diagnose(),
    ?assertEqual(true, maps:get(encrypted, Diag)),
    application:unset_env(nestd, secret_store_key),
    ok.

b1_ownership_wired() ->
    {ok, 1} = nestd_fleet:claim_cell("agent", "owned1", "other-node"),
    ?assertMatch({error, {owned_by, "other-node", 1}},
                 nestd_router:send("agent", "owned1", <<"hi">>)),
    {ok, _} = nestd_fleet:force_expire_cell("agent", "owned1"),
    {ok, State} = nestd_router:send("agent", "owned1", <<"hi">>),
    ?assertEqual(1, maps:get(count, State)),
    {ok, Rec} = nestd_fleet:owner("agent", "owned1"),
    ?assertEqual(2, maps:get(epoch, Rec)),
    %% Expired ownership fences the resident cell's next persist.
    {ok, _} = nestd_fleet:force_expire_cell("agent", "owned1"),
    ?assertMatch({error, {persist_refused, _}},
                 nestd_router:send("agent", "owned1", <<"again">>)),
    timer:sleep(100),
    {ok, State2} = nestd_router:send("agent", "owned1", <<"again">>),
    ?assert(maps:get(count, State2) >= 2),
    ok.

b2_b3_store() ->
    {ok, _} = nestd_store:put("v11/key", #{a => 1}),
    Path = filename:join(nestd_store:dir(), "v11/key"),
    {ok, Info} = file:read_file_info(Path),
    ?assertEqual(8#600, element(8, Info) band 8#777),
    {ok, DirInfo} = file:read_file_info(nestd_store:dir()),
    ?assertEqual(8#700, element(8, DirInfo) band 8#777),
    %% Corrupt is typed, never not_found.
    ok = file:write_file(Path, <<"garbage">>),
    ?assertEqual({error, {corrupt, "v11/key"}}, nestd_store:get("v11/key")),
    %% put_cas none: exactly one winner, no torn file.
    Parent = self(),
    [spawn(fun() -> Parent ! {cas, nestd_store:put_cas(
                                     "v11/race", N, none)} end)
     || N <- lists:seq(1, 20)],
    Results = [receive {cas, R} -> R after 5000 -> timeout end
               || _ <- lists:seq(1, 20)],
    ?assertEqual(1, length([1 || {ok, 1} <- Results])),
    ?assertEqual(19, length([1 || {error, conflict} <- Results])),
    ok.

b4_b5_guarded_watermark() ->
    application:set_env(nestd, node_id, "v11-node", [{persistent, true}]),
    {ok, 1} = nestd_fleet:claim_cell("agent", "wm1", "v11-node"),
    {ok, _} = nestd_fleet:write_state_guarded(
                "agent", "wm1", 1, #{count => 1}),
    {ok, _} = nestd_fleet:force_expire_cell("agent", "wm1"),
    %% Expired ownership write refused.
    ?assertMatch({error, {ownership_expired, 1}},
                 nestd_fleet:write_state_guarded(
                   "agent", "wm1", 1, #{count => 99})),
    {ok, 2} = nestd_fleet:claim_cell("agent", "wm1", "v11-node"),
    %% Acked epoch-1 state carries via watermark.
    ?assertEqual({ok, 2, #{count => 1}},
                 nestd_fleet:read_state_guarded("agent", "wm1")),
    {ok, _} = nestd_fleet:write_state_guarded(
                "agent", "wm1", 2, #{count => 2}),
    %% Delete current state: no resurrection of epoch 1.
    ok = nestd_store:delete("cells/agent/wm1/epoch-2/state"),
    ?assertEqual(not_found, nestd_fleet:read_state_guarded("agent", "wm1")),
    ok.

b6_sql() ->
    Db = "v11db",
    ok = nestd_sql:create_table(Db, "t"),
    {ok, 1} = nestd_sql:insert(Db, "t", #{<<"n">> => 1}),
    {ok, 3} = nestd_sql:insert_batch(Db, "t",
                                     [#{<<"n">> => 2}, #{<<"n">> => 3}]),
    %% Torn tail truncated, rows intact.
    Log = filename:join([nestd_store:dir(), "sql", Db, "log.bin"]),
    {ok, Fd} = file:open(Log, [append, raw]),
    ok = file:write(Fd, <<999:32, 1:32, "x">>),
    ok = file:close(Fd),
    %% Force reload via cache eviction: delete cache entry.
    ets:delete(nestd_sql_cache, Db),
    {ok, Rows} = nestd_sql:select(Db, "t"),
    ?assertEqual(3, length(Rows)),
    %% Tx optimistic abort on concurrent write.
    ok = nestd_sql:begin_tx(Db),
    {ok, _} = nestd_sql:insert(Db, "t", #{<<"n">> => 4}),
    Parent = self(),
    spawn(fun() -> Parent ! {ins, nestd_sql:insert(Db, "t",
                                                   #{<<"n">> => 5})} end),
    receive {ins, {ok, _}} -> ok after 5000 -> error(insert_timeout) end,
    ?assertEqual({error, {tx_conflict, Db}}, nestd_sql:commit_tx(Db)),
    %% Locked mutations work (delete/drop/index).
    ok = nestd_sql:create_index(Db, "t", <<"n">>, #{unique => true}),
    {ok, _} = nestd_sql:delete(Db, "t", #{<<"n">> => 5}),
    ok = nestd_sql:drop_index(Db, "t", <<"n">>),
    %% Batch error propagates in tx.
    ok = nestd_sql:create_index(Db, "t", <<"n">>, #{unique => true}),
    ?assertMatch({error, {unique_violation, _, _}},
                 nestd_sql:transaction(Db, fun() ->
                     nestd_sql:insert_batch(Db, "t", [#{<<"n">> => 1}])
                 end)),
    ok.

b7_queue() ->
    ?assertMatch({error, {invalid_pull_batch_n, 0}},
                 nestd_queue:pull_batch("v11q", 0)),
    ?assertEqual({error, delivery_token_required},
                 nestd_queue:ack("v11q", 999999)),
    ?assertEqual({error, unknown},
                 nestd_queue:ack("v11q", 999999, <<"t">>)),
    {ok, Id} = nestd_queue:push("v11q", <<"m">>),
    {ok, Id, <<"m">>, Tok} = nestd_queue:pull("v11q"),
    ok = nestd_queue:ack("v11q", Id, Tok),
    ok.

b9_b10_waker_alarm() ->
    ?assertMatch({error, {invalid_alarm_ms, -1}},
                 nestd_router:set_alarm("agent", "x", -1)),
    ?assertMatch({error, {invalid_alarm_ms, -5}},
                 nestd_waker:set_hint("agent", "x", -5, <<"m">>)),
    Past = erlang:system_time(millisecond) - 1000,
    ok = nestd_waker:set_hint("agent", "wake11", Past, <<"wake">>),
    {ok, 1} = nestd_waker:scan_now(),
    %% Fired hint deleted; second scan does not refire.
    ?assertEqual(not_found,
                 nestd_fleet:store_get("alarms/agent/wake11")),
    {ok, 0} = nestd_waker:scan_now(),
    {ok, State} = nestd_router:get_state("agent", "wake11"),
    ?assertEqual(1, maps:get(count, State)),
    ok.

b16_sqlite() ->
    case nestd_sqlite:available() of
        false -> ok;
        true ->
            Db = filename:join(nestd_store:dir(), "v11-sqlite.db"),
            {ok, Out} = nestd_sqlite:query(Db, "PRAGMA busy_timeout"),
            ?assert(binary:match(Out, <<"5000">>) =/= nomatch),
            ok
    end.

b17_b18_kv() ->
    ok = nestd_kv:put("v11ns", "k", <<"v1">>),
    {ok, <<"v1">>, Ts} = nestd_kv:get_versioned("v11ns", "k"),
    ok = nestd_kv:delete("v11ns", "k"),
    ?assertEqual(not_found, nestd_kv:get("v11ns", "k")),
    %% Older put cannot resurrect tombstone.
    ?assertMatch({stale, _},
                 nestd_kv:apply_entry("v11ns", "k",
                                      {value, <<"old">>, 0}, Ts)),
    ?assertEqual(not_found, nestd_kv:get("v11ns", "k")),
    %% kv_fast delete/flush race shape.
    {ok, _} = nestd_kv_fast:ensure_started(),
    ok = nestd_kv_fast:put("v11ns", "fk", <<"dirty">>),
    ok = nestd_kv_fast:delete("v11ns", "fk"),
    {ok, _} = nestd_kv_fast:flush(),
    ?assertEqual(not_found, nestd_kv_fast:get("v11ns", "fk")),
    ?assertEqual(not_found, nestd_kv:get("v11ns", "fk")),
    ok.

b19_deploy() ->
    Dir = "/tmp/nestd-v11-app-" ++ os:getpid(),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    ok = file:write_file(filename:join(Dir, "nestd.yml"), "http_port: 1\n"),
    ok = file:write_file(filename:join(Dir, "app.txt"), "v1"),
    Parent = self(),
    [spawn(fun() -> Parent ! {dep, nestd_deploy:deploy(Dir)} end)
     || _ <- lists:seq(1, 8)],
    Results = [receive {dep, R} -> R after 10000 -> timeout end
               || _ <- lists:seq(1, 8)],
    Gens = lists:sort([G || {ok, G} <- Results]),
    ?assertEqual(8, length(Gens)),
    ?assertEqual(lists:seq(hd(Gens), hd(Gens) + 7), Gens),
    Cur = nestd_deploy:current_generation(),
    {ok, Bin} = nestd_deploy:fetch_bundle(Cur),
    ?assert(byte_size(Bin) > 0),
    {ok, Prev} = nestd_deploy:rollback(),
    {ok, Rec} = nestd_deploy:current(),
    ?assertEqual(Prev, maps:get(generation, Rec)),
    ?assert(maps:get(sha256, Rec) =/= <<>>),
    %% Trailing slash Dir normalized.
    {ok, _} = nestd_deploy:deploy(Dir ++ "/"),
    ok.

b20_backup() ->
    Out = filename:join(nestd_store:dir(), "v11-backup.snap"),
    {ok, #{files := N}} = nestd_backup:backup(Out),
    ?assert(N > 0),
    {ok, Packed} = file:read_file(Out),
    ?assertEqual(nomatch,
                 binary:match(Packed, <<"v11-operator-secret">>)),
    Target = "/tmp/nestd-v11-restore-" ++ os:getpid(),
    _ = file:del_dir_r(Target),
    {ok, #{files := Restored}} = nestd_backup:restore(Out, Target),
    ?assert(Restored > 0),
    ?assertEqual(false,
                 filelib:is_regular(filename:join(Target,
                                                  "operator.secret"))),
    ?assertMatch({error, {restore_target_not_empty, _}},
                 nestd_backup:restore(Out, Target)),
    ok.

b21_s3() ->
    %% Fake S3: 200 without ETag = ambiguous; 409 = conflict.
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false},
                                      {ip, {127,0,0,1}}]),
    {ok, Port} = inet:port(Listen),
    spawn(fun() -> fake_s3_loop(Listen) end),
    Cfg = #{endpoint => "http://127.0.0.1:" ++ integer_to_list(Port),
            bucket => "b", access => "ak", secret => "sk",
            region => "us-east-1"},
    ?assertEqual({error, ambiguous, missing_etag},
                 nestd_s3:put_conditional(Cfg, "k ey/1", <<"x">>, none)),
    ?assertEqual(conflict,
                 nestd_s3:put_conditional(Cfg, "conflict", <<"x">>, none)),
    gen_tcp:close(Listen),
    ok.
fake_s3_loop(Listen) ->
    case gen_tcp:accept(Listen, 5000) of
        {ok, S} ->
            Req = recv_http_req(S, <<>>),
            Resp = case binary:match(Req, <<"conflict">>) of
                       {_, _} -> <<"HTTP/1.1 409 Conflict\r\n"
                                   "Content-Length: 0\r\n\r\n">>;
                       nomatch -> <<"HTTP/1.1 200 OK\r\n"
                                    "Content-Length: 0\r\n\r\n">>
                   end,
            gen_tcp:send(S, Resp),
            gen_tcp:close(S),
            fake_s3_loop(Listen);
        _ -> ok
    end.

b22_gate() ->
    {ok, Gate} = nestd_gate:start_link(),
    Opts = #{proof => fun() -> ok end, epoch => 1,
             ownership => fun() -> {ok, 1} end},
    {ok, _Ref} = nestd_gate:submit_group(Gate, g1, r1, Opts, 60000),
    ?assertMatch({error, {epoch_mismatch, 1, 2}},
                 nestd_gate:submit_group(
                   Gate, g1, r2, Opts#{epoch := 2}, 60000)),
    ?assertMatch({error, {invalid_gate_options, epoch}},
                 nestd_gate:submit_group(
                   Gate, g2, r3, maps:remove(epoch, Opts), 10)),
    nestd_gate:stop(Gate),
    %% Proof timeout: never releases.
    Slow = #{proof => fun() -> timer:sleep(500), ok end, epoch => 1,
             ownership => fun() -> {ok, 1} end, timeout_ms => 50},
    ?assertEqual({error, {proof_timeout, 50}},
                 nestd_gate:release_after_proven(reply, Slow)),
    %% Worker DOWN notifies waiter.
    {ok, Gate2} = nestd_gate:start_link(),
    {ok, Ref} = nestd_gate:submit(
                  Gate2, reply, fun() -> exit(self(), kill) end),
    receive
        {gate_failed, Ref, {durability_crashed, _}} -> ok
    after 3000 -> error(gate_down_not_notified)
    end,
    nestd_gate:stop(Gate2),
    ok.

m_http_json_assets() ->
    %% Exact Content-Length header name only.
    Resp = raw(<<"POST /cell/agent/m1/message HTTP/1.1\r\nHost: x\r\n"
                 "Authorization: Bearer v11-data-token-0123456789abcdef\r\n"
                 "X-Content-Length: 999\r\nContent-Length: 2\r\n\r\n{}">>),
    ?assert(binary:match(Resp, <<"200">>) =/= nomatch),
    ?assert(binary:match(Resp, <<"nosniff">>) =/= nomatch),
    %% JSON dup/depth/control rejected.
    ?assertMatch({'EXIT', _},
                 (catch nestd_json:decode(<<"{\"a\":1,\"a\":2}">>))),
    Deep = iolist_to_binary([lists:duplicate(150, "["),
                             lists:duplicate(150, "]")]),
    ?assertMatch({'EXIT', _}, (catch nestd_json:decode(Deep))),
    ?assertMatch({'EXIT', _},
                 (catch nestd_json:decode(<<"\"a", 1, "b\"">>))),
    %% Assets symlink/dotfile refused.
    Assets = "/tmp/nestd-v11-assets-" ++ os:getpid(),
    ok = filelib:ensure_dir(filename:join(Assets, "x")),
    ok = file:write_file(filename:join(Assets, "ok.txt"), <<"ok">>),
    ok = file:write_file(filename:join(Assets, ".hidden"), <<"no">>),
    _ = file:make_symlink("/etc/passwd", filename:join(Assets, "link.txt")),
    Old = application:get_env(nestd, assets_dir, "assets"),
    application:set_env(nestd, assets_dir, Assets, [{persistent, true}]),
    ?assertMatch({ok, _, <<"ok">>}, nestd_assets:serve("ok.txt")),
    ?assertEqual({error, traversal}, nestd_assets:serve(".hidden")),
    ?assertEqual({error, traversal}, nestd_assets:serve("link.txt")),
    application:set_env(nestd, assets_dir, Old, [{persistent, true}]),
    ok.
