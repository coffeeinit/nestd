%% Sep-B: larger separate tests for objects / workflow /
%% cron+alarm+waker / pubsub / RPC / WebSocket.
%% Each run_*/0 is meant for a FRESH Erlang process with a
%% FRESH store (harness: scripts/test-separate.sh sets
%% NESTD_STORE_DIR, NESTD_HTTP_PORT, NESTD_WS_PORT, tokens).
%% The app may already be started by the harness or not:
%% boot/0 starts it only if needed, honouring the harness env
%% (standalone runs get a temp store + free ports + tokens).
%% Restart checks stop/start the app in-process against the
%% same store. Every suite prints one SEP_COUNT line and
%% returns ok; any failed assert raises.
-module(nestd_sep_b_tests).
-export([run_objects/0, run_workflow/0, run_cron/0,
         run_pubsub/0, run_rpc/0, run_ws/0]).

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

bump() -> put(sepb_checks, get_checks() + 1), ok.
get_checks() -> case get(sepb_checks) of undefined -> 0; N -> N end.

finish(Name, Detail) ->
    io:format("SEP_COUNT ~s checks=~p ~s~n",
              [Name, get_checks(), Detail]),
    ok.

uniq() ->
    integer_to_list(erlang:unique_integer([positive])) ++
    integer_to_list(erlang:system_time(microsecond) rem 1000000).

%% ---------------- harness / boot / restart ----------------

boot() ->
    case whereis(nestd_sup) of
        undefined -> boot_fresh();
        _ -> ok
    end,
    ?assert(whereis(nestd_router) =/= undefined),
    ?assert(whereis(nestd_workflow) =/= undefined),
    ok.

boot_fresh() ->
    ensure_os_env("NESTD_STORE_DIR",
                  fun() -> "/tmp/nestd-sep-b-" ++ os:getpid() ++
                           "-" ++ uniq() ++ "/data" end),
    ensure_ports(),
    ensure_os_env("NESTD_BIND", fun() -> "127.0.0.1" end),
    ensure_os_env("NESTD_ALLOW_FAKE", fun() -> "1" end),
    ensure_os_env("NESTD_OPERATOR_SECRET",
                  fun() -> "sepb-operator-secret-0123456789" end),
    ensure_os_env("NESTD_DATA_TOKEN",
                  fun() -> "sepb-data-token-0123456789abcdef" end),
    ensure_os_env("NESTD_OPERATOR_TOKEN",
                  fun() -> "sepb-operator-token-0123456789ab" end),
    ensure_os_env("NESTD_ADMIN_TOKEN",
                  fun() -> "sepb-admin-token-0123456789abcdef" end),
    start_app(50).

ensure_os_env(Name, Make) ->
    case os:getenv(Name) of
        false -> os:putenv(Name, Make());
        "" -> os:putenv(Name, Make());
        _ -> ok
    end.

ensure_ports() ->
    Http = os:getenv("NESTD_HTTP_PORT"),
    Ws = os:getenv("NESTD_WS_PORT"),
    case {Http, Ws} of
        {false, false} ->
            P1 = free_port(), P2 = free_port(),
            os:putenv("NESTD_HTTP_PORT", integer_to_list(P1)),
            os:putenv("NESTD_WS_PORT",
                      integer_to_list(case P2 =:= P1 of
                                          true -> free_port();
                                          false -> P2
                                      end));
        {false, _} ->
            os:putenv("NESTD_HTTP_PORT", integer_to_list(free_port()));
        {_, false} ->
            os:putenv("NESTD_WS_PORT", integer_to_list(free_port()));
        _ -> ok
    end.

free_port() ->
    {ok, L} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, P} = inet:port(L),
    gen_tcp:close(L),
    P.

start_app(0) -> error(app_start_failed);
start_app(N) ->
    case application:ensure_all_started(nestd) of
        {ok, _} -> ok;
        {error, _E} -> timer:sleep(100), start_app(N - 1)
    end.

%% Stop + start against the same store/ports/tokens. App-env
%% values the harness (or a suite) set programmatically are
%% captured and re-applied persistent; NESTD_* os env (store,
%% ports, tokens) is re-read by nestd_app on every boot.
restart() ->
    Saved = capture_env(),
    _ = application:stop(nestd),
    wait_down(50),
    reapply_env(Saved),
    start_app(50),
    ?assert(whereis(nestd_router) =/= undefined),
    ok.

%% Boot must fail (typed), e.g. corrupt workflow state: no
%% silent empty-state resurrection.
restart_expect_fail() ->
    Saved = capture_env(),
    _ = application:stop(nestd),
    wait_down(50),
    reapply_env(Saved),
    case application:ensure_all_started(nestd) of
        {error, _} -> bump(), ok;
        {ok, _} -> error(expected_boot_failure_but_started)
    end.

capture_env() ->
    Keys = [store_dir, http_port, ws_port, idle_ms, lease_ttl_ms,
            data_auth, rpc_bindings, cell_history_cap,
            ws_max_connections, node_id],
    [{K, V} || K <- Keys,
               {ok, V} <- [application:get_env(nestd, K)]].

reapply_env(Saved) ->
    [application:set_env(nestd, K, V, [{persistent, true}])
     || {K, V} <- Saved],
    ok.

wait_down(0) -> error(app_did_not_stop);
wait_down(N) ->
    case whereis(nestd_sup) of
        undefined -> ok;
        _ -> timer:sleep(100), wait_down(N - 1)
    end.

wait_until(Fun, TimeoutMs, Label) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    wait_until_loop(Fun, Deadline, Label).

wait_until_loop(Fun, Deadline, Label) ->
    case (catch Fun()) of
        true -> bump(), ok;
        _ ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true -> error({wait_until_timeout, Label});
                false -> timer:sleep(25),
                         wait_until_loop(Fun, Deadline, Label)
            end
    end.

%% Run Fun(1..N) in parallel workers; results in worker order.
parallel(N, Fun) ->
    Self = self(),
    Pids = [spawn(fun() -> Self ! {done, self(), (catch Fun(I))} end)
            || I <- lists:seq(1, N)],
    [receive {done, Pid, R} -> R
     after 180000 -> error({parallel_timeout, Pid})
     end || Pid <- Pids].

parallel_ok(N, Fun) ->
    Rs = parallel(N, Fun),
    [case R of
         ok -> ok;
         _ -> error({parallel_worker_failed, R})
     end || R <- Rs],
    bump(),
    ok.

cell_count(Class, Id) ->
    case nestd_router:peek_state(Class, Id) of
        {ok, S} -> maps:get(count, S, 0);
        not_found -> 0;
        {error, E} -> error({peek_state, Class, Id, E})
    end.

cell_messages(Class, Id) ->
    case nestd_router:peek_state(Class, Id) of
        {ok, S} -> maps:get(messages, S, []);
        not_found -> [];
        {error, E} -> error({peek_state, Class, Id, E})
    end.

hex(Bin) ->
    list_to_binary([io_lib:format("~2.16.0b", [X])
                    || <<X>> <= Bin]).

%% ============================ objects ============================

run_objects() ->
    boot(),
    Sfx = uniq(),
    B = "sepb" ++ Sfx,
    B2 = "sepb2" ++ Sfx,
    %% 1000 objects: concurrent put (20 workers x 50), then
    %% verify every get, sample heads, list + prefix list.
    parallel_ok(20, fun(W) ->
        [begin I = (W - 1) * 50 + J,
               ok = nestd_objects:put(B, obj_key(I), obj_payload(I),
                                      #{idx => I})
         end || J <- lists:seq(1, 50)],
        ok
    end),
    parallel_ok(20, fun(W) ->
        [begin I = (W - 1) * 50 + J,
               {ok, P} = nestd_objects:get(B, obj_key(I)),
               true = (P =:= obj_payload(I))
         end || J <- lists:seq(1, 50)],
        ok
    end),
    [begin {ok, M} = nestd_objects:head(B, obj_key(I)),
           P = obj_payload(I),
           ?assertEqual(byte_size(P), maps:get(size, M)),
           ?assertEqual(I, maps:get(idx, M)),
           ?assertEqual(hex(crypto:hash(sha256, P)),
                        maps:get(sha256, M)),
           ?assertEqual(hex(crypto:hash(md5, P)),
                        maps:get(etag, M))
     end || I <- lists:seq(1, 1000, 37)],
    Listed = nestd_objects:list(B),
    ?assertEqual(1000, length(Listed)),
    ?assertEqual(lists:sort([obj_key(I) || I <- lists:seq(1, 1000)]),
                 lists:sort(Listed)),
    ?assertEqual(100, length(nestd_objects:list(B, "dir3/"))),
    ?assertEqual([], nestd_objects:list(B2)),
    ?assertEqual([], nestd_objects:list(B, "nope/")),
    %% Overwrite + same-key concurrent puts: final value is one
    %% of the writers, never torn.
    ok = nestd_objects:put(B, "over", <<"v1">>),
    ok = nestd_objects:put(B, "over", <<"v2-longer">>),
    ?assertEqual({ok, <<"v2-longer">>}, nestd_objects:get(B, "over")),
    {ok, OverMeta} = nestd_objects:head(B, "over"),
    ?assertEqual(9, maps:get(size, OverMeta)),
    parallel_ok(20, fun(W) ->
        V = <<"writer-", (integer_to_binary(W))/binary>>,
        [ok = nestd_objects:put(B, "hot", V) || _ <- lists:seq(1, 10)],
        ok
    end),
    {ok, Hot} = nestd_objects:get(B, "hot"),
    ?assert(lists:member(Hot, [<<"writer-",
                                 (integer_to_binary(W))/binary>>
                               || W <- lists:seq(1, 20)])),
    %% Empty / all-bytes / nested / spaced keys.
    ok = nestd_objects:put(B, "empty", <<>>),
    ?assertEqual({ok, <<>>}, nestd_objects:get(B, "empty")),
    AllBytes = << <<X>> || X <- lists:seq(0, 255) >>,
    ok = nestd_objects:put(B, "a/b/c/all.bin", AllBytes),
    ?assertEqual({ok, AllBytes},
                 nestd_objects:get(B, "a/b/c/all.bin")),
    ok = nestd_objects:put(B, "sp ace/q?x", <<"sp">>),
    ?assertEqual({ok, <<"sp">>}, nestd_objects:get(B, "sp ace/q?x")),
    ?assert(lists:member("a/b/c/all.bin", nestd_objects:list(B))),
    %% Ranges on a 10000-byte object + invalid ranges.
    Big = << <<(I rem 256)>> || I <- lists:seq(0, 9999) >>,
    ok = nestd_objects:put(B, "big.bin", Big),
    {ok, R1, #{start := 0, 'end' := 0, size := 10000}} =
        nestd_objects:get_range(B, "big.bin", {0, 0}),
    ?assertEqual(binary:part(Big, 0, 1), R1),
    {ok, Big, _} = nestd_objects:get_range(B, "big.bin", {0, 9999}),
    {ok, R3, #{start := 9990, 'end' := 9999}} =
        nestd_objects:get_range(B, "big.bin", {9990, 999999}),
    ?assertEqual(binary:part(Big, 9990, 10), R3),
    {ok, R4, _} = nestd_objects:get_range(B, "big.bin", {5000, open}),
    ?assertEqual(binary:part(Big, 5000, 5000), R4),
    {ok, R5, #{start := 9999}} =
        nestd_objects:get_range(B, "big.bin", {suffix, 1}),
    ?assertEqual(binary:part(Big, 9999, 1), R5),
    {ok, Big, _} = nestd_objects:get_range(B, "big.bin",
                                           {suffix, 20000}),
    [?assertEqual({error, invalid_range},
                  nestd_objects:get_range(B, "big.bin", R))
     || R <- [{-1, 5}, {5, 4}, {10000, open}, {10000, 10001},
              {suffix, 0}, {suffix, -3}, foo, {1.5, 2}, {0, -1}]],
    ?assertEqual(not_found,
                 nestd_objects:get_range(B, "missing", {0, 1})),
    ?assertEqual({error, invalid_range},
                 nestd_objects:get_range(B, "empty", {0, open})),
    ?assertEqual(not_found, nestd_objects:get(B, "missing")),
    ?assertEqual(not_found, nestd_objects:head(B, "missing")),
    %% Invalid bucket/key: typed errors, never crashes.
    [?assertMatch({error, _}, nestd_objects:put(B, K, <<"v">>))
     || K <- ["../x", "", "a//b", "a/./b", "a/../b"]],
    [?assertMatch({error, _}, nestd_objects:head(B, K))
     || K <- ["../x", ""]],
    [?assertMatch({error, _}, nestd_objects:get(B, K))
     || K <- ["../x", ""]],
    [?assertMatch({error, _}, nestd_objects:delete(B, K))
     || K <- ["../x", ""]],
    ?assertMatch({error, _}, nestd_objects:put("../evil", "k", <<"v">>)),
    ?assertMatch({error, _}, nestd_objects:put(B, "k", not_binary)),
    ?assertMatch({error, _},
                 nestd_objects:create_multipart("../evil", "k")),
    %% Multipart: 60 parts uploaded out of order in parallel.
    {ok, Up} = nestd_objects:create_multipart(B, "multi.bin"),
    PartBin = fun(N) -> binary:copy(<<N>>, 100 + N) end,
    parallel_ok(12, fun(W) ->
        [begin N = (W - 1) * 5 + J,
               {ok, E} = nestd_objects:upload_part(
                           B, "multi.bin", Up, N, PartBin(N)),
               true = (E =:= hex(crypto:hash(md5, PartBin(N))))
         end || J <- lists:reverse(lists:seq(1, 5))],
        ok
    end),
    {ok, Parts} = nestd_objects:list_parts(B, "multi.bin", Up),
    ?assertEqual([{N, hex(crypto:hash(md5, PartBin(N)))}
                  || N <- lists:seq(1, 60)], Parts),
    %% complete errors: non-ascending, duplicate, etag, empty.
    ?assertMatch({error, _},
                 nestd_objects:complete_multipart(
                   B, "multi.bin", Up, lists:reverse(Parts))),
    [{1, E1} | _] = Parts,
    ?assertMatch({error, _},
                 nestd_objects:complete_multipart(
                   B, "multi.bin", Up, [{1, E1}, {1, E1}])),
    ?assertMatch({error, {etag_mismatch, 1}},
                 nestd_objects:complete_multipart(
                   B, "multi.bin", Up, [{1, <<"deadbeef">>}])),
    ?assertMatch({error, _},
                 nestd_objects:complete_multipart(B, "multi.bin",
                                                  Up, [])),
    {ok, #{size := MultiSize, parts := 60}} =
        nestd_objects:complete_multipart(B, "multi.bin", Up, Parts),
    ExpectedMulti = iolist_to_binary([PartBin(N)
                                      || N <- lists:seq(1, 60)]),
    ?assertEqual(byte_size(ExpectedMulti), MultiSize),
    ?assertEqual({ok, ExpectedMulti},
                 nestd_objects:get(B, "multi.bin")),
    ?assertMatch({error, unknown_upload},
                 nestd_objects:list_parts(B, "multi.bin", Up)),
    %% Abort + unknown-upload + invalid part errors.
    {ok, Up2} = nestd_objects:create_multipart(B, "abort.bin"),
    {ok, _} = nestd_objects:upload_part(B, "abort.bin", Up2, 1, <<"x">>),
    ok = nestd_objects:abort_multipart(B, "abort.bin", Up2),
    ?assertMatch({error, unknown_upload},
                 nestd_objects:upload_part(B, "abort.bin", Up2, 2,
                                           <<"y">>)),
    ?assertEqual(not_found, nestd_objects:get(B, "abort.bin")),
    ok = nestd_objects:abort_multipart(B, "abort.bin", "no-such"),
    ?assertMatch({error, unknown_upload},
                 nestd_objects:complete_multipart(
                   B, "x", "no-such", [{1, <<"e">>}])),
    {ok, Up3} = nestd_objects:create_multipart(B, "badpart.bin"),
    [?assertMatch({error, _},
                  nestd_objects:upload_part(B, "badpart.bin", Up3,
                                            N, <<"x">>))
     || N <- [0, -1, 1.5, "1"]],
    ?assertMatch({error, _},
                 nestd_objects:upload_part(B, "badpart.bin", Up3, 1,
                                           not_binary)),
    %% Stray files in the upload dir are skipped by list_parts;
    %% a part whose data file vanished is a typed error.
    {ok, SE1} = nestd_objects:upload_part(B, "badpart.bin", Up3, 1,
                                          <<"aa">>),
    {ok, SE2} = nestd_objects:upload_part(B, "badpart.bin", Up3, 2,
                                          <<"bb">>),
    UpDir = filename:join([nestd_store:dir(), "objects", B,
                           ".multipart", Up3]),
    ok = file:write_file(filename:join(UpDir, "junk"), <<"j">>),
    ok = file:write_file(filename:join(UpDir, "12x"), <<"j">>),
    ?assertEqual({ok, [{1, SE1}, {2, SE2}]},
                 nestd_objects:list_parts(B, "badpart.bin", Up3)),
    ok = file:delete(filename:join(UpDir, "2")),
    ?assertEqual({error, {missing_part, 2}},
                 nestd_objects:complete_multipart(
                   B, "badpart.bin", Up3, [{1, SE1}, {2, SE2}])),
    ok = nestd_objects:abort_multipart(B, "badpart.bin", Up3),
    %% Fake S3 conditional writes (in-process fake, see below).
    fake_s3_checks(),
    %% Restart: objects + a staged multipart survive.
    ok = nestd_objects:put(B, "marker", <<"before-restart">>),
    {ok, UpR} = nestd_objects:create_multipart(B, "restart.bin"),
    {ok, RE1} = nestd_objects:upload_part(B, "restart.bin", UpR, 1,
                                          <<"re-">>),
    {ok, RE2} = nestd_objects:upload_part(B, "restart.bin", UpR, 2,
                                          <<"start">>),
    restart(),
    ?assertEqual({ok, <<"before-restart">>},
                 nestd_objects:get(B, "marker")),
    ?assertEqual({ok, [{1, RE1}, {2, RE2}]},
                 nestd_objects:list_parts(B, "restart.bin", UpR)),
    {ok, _} = nestd_objects:complete_multipart(
                B, "restart.bin", UpR, [{1, RE1}, {2, RE2}]),
    ?assertEqual({ok, <<"re-start">>},
                 nestd_objects:get(B, "restart.bin")),
    ?assertEqual(100, length(nestd_objects:list(B, "dir3/"))),
    %% Corrupt meta: head is a typed error, data still readable,
    %% re-put repairs. Tampered data: head sha detects it.
    ok = nestd_objects:put(B, "corruptmeta", <<"data">>),
    MetaPath = filename:join([nestd_store:dir(), "objects", B,
                              "corruptmeta.meta"]),
    ok = file:write_file(MetaPath, <<"garbage">>),
    ?assertMatch({error, {corrupt, _}},
                 nestd_objects:head(B, "corruptmeta")),
    ?assertEqual({ok, <<"data">>},
                 nestd_objects:get(B, "corruptmeta")),
    ok = nestd_objects:put(B, "corruptmeta", <<"data2">>),
    {ok, _} = nestd_objects:head(B, "corruptmeta"),
    ok = nestd_objects:put(B, "tampered", <<"original">>),
    ok = file:write_file(filename:join([nestd_store:dir(), "objects",
                                        B, "tampered"]),
                         <<"tampered!">>),
    {ok, TamMeta} = nestd_objects:head(B, "tampered"),
    ?assert(maps:get(sha256, TamMeta) =/=
            hex(crypto:hash(sha256, <<"tampered!">>))),
    ok = nestd_objects:delete(B, "tampered"),
    %% Corrupt multipart manifest: typed errors everywhere.
    {ok, UpC} = nestd_objects:create_multipart(B, "corrupt.bin"),
    ManifestPath = filename:join([nestd_store:dir(), "objects", B,
                                  ".multipart", UpC, "manifest"]),
    ok = file:write_file(ManifestPath, <<"garbage">>),
    ?assertMatch({error, {corrupt, _}},
                 nestd_objects:upload_part(B, "corrupt.bin", UpC, 1,
                                           <<"x">>)),
    ?assertMatch({error, {corrupt, _}},
                 nestd_objects:list_parts(B, "corrupt.bin", UpC)),
    ?assertMatch({error, {corrupt, _}},
                 nestd_objects:complete_multipart(
                   B, "corrupt.bin", UpC, [{1, <<"e">>}])),
    ok = nestd_objects:abort_multipart(B, "corrupt.bin", UpC),
    %% Delete half the 1000, verify, delete the rest + extras.
    parallel_ok(10, fun(W) ->
        [ok = nestd_objects:delete(B, obj_key((W - 1) * 50 + J))
         || J <- lists:seq(1, 50)],
        ok
    end),
    ?assertEqual(not_found, nestd_objects:get(B, obj_key(1))),
    ?assertEqual(not_found, nestd_objects:head(B, obj_key(500))),
    ?assertEqual(50, length(nestd_objects:list(B, "dir3/"))),
    ok = nestd_objects:delete(B, obj_key(1)),
    ok = nestd_objects:delete(B, "never-existed"),
    [ok = nestd_objects:delete(B, obj_key(I))
     || I <- lists:seq(501, 1000)],
    ?assertEqual([], [K || K <- nestd_objects:list(B),
                           lists:prefix("dir", K)]),
    finish("objects",
           "objects=1000 multipart_parts=60 s3_race=50 "
           "restart=1 corrupt=meta+manifest+tamper").

obj_key(I) ->
    "dir" ++ integer_to_list(I rem 10) ++ "/obj-" ++
    integer_to_list(I) ++ ".bin".

obj_payload(I) ->
    <<I:32, (binary:copy(<<(I rem 251)>>, I rem 613))/binary>>.

%% ---- fake S3: conditional PUT/GET/HEAD/DELETE over real HTTP,
%% serialized by a single accept loop so the 50-way
%% If-None-Match race has exactly one winner. ----
fake_s3_checks() ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false},
                                      {ip, {127, 0, 0, 1}},
                                      {reuseaddr, true}]),
    {ok, Port} = inet:port(Listen),
    Self = self(),
    spawn(fun() -> fake_s3_loop(Listen, Self, #{}) end),
    Cfg = #{endpoint => "http://127.0.0.1:" ++ integer_to_list(Port),
            bucket => "bkt", access => "ak", secret => "sk",
            region => "us-east-1"},
    ?assertEqual({ok, conditional_writes_honoured},
                 nestd_s3:diagnose(Cfg)),
    {applied, E1} = nestd_s3:put_conditional(Cfg, "k1", <<"a">>, none),
    ?assertEqual(conflict,
                 nestd_s3:put_conditional(Cfg, "k1", <<"b">>, none)),
    ?assertEqual({ok, E1, <<"a">>}, nestd_s3:get(Cfg, "k1")),
    ?assertEqual({ok, E1}, nestd_s3:head(Cfg, "k1")),
    ?assertEqual(conflict,
                 nestd_s3:put_conditional(Cfg, "k1", <<"b">>,
                                          {etag, "\"stale\""})),
    {applied, E2} = nestd_s3:put_conditional(Cfg, "k1", <<"b">>,
                                             {etag, E1}),
    ?assert(E2 =/= E1),
    ?assertEqual({ok, E2, <<"b">>}, nestd_s3:get(Cfg, "k1")),
    %% If-Match on a missing key conflicts, never creates.
    ?assertEqual(conflict,
                 nestd_s3:put_conditional(Cfg, "missing", <<"x">>,
                                          {etag, E2})),
    ?assertEqual(not_found, nestd_s3:get(Cfg, "missing")),
    ?assertEqual(not_found, nestd_s3:head(Cfg, "missing")),
    ok = nestd_s3:delete(Cfg, "k1"),
    ?assertEqual(not_found, nestd_s3:get(Cfg, "k1")),
    ok = nestd_s3:delete(Cfg, "k1"),
    %% Ambiguous outcomes are never reported as applied/conflict.
    ?assertEqual({error, ambiguous, missing_etag},
                 nestd_s3:put_conditional(Cfg, "special/noetag",
                                          <<"x">>, none)),
    ?assertMatch({error, ambiguous, {http, 500}},
                 nestd_s3:put_conditional(Cfg, "special/500",
                                          <<"x">>, none)),
    ?assertEqual(conflict,
                 nestd_s3:put_conditional(Cfg, "special/412",
                                          <<"x">>, none)),
    DeadCfg = Cfg#{endpoint := "http://127.0.0.1:" ++
                                integer_to_list(free_port())},
    ?assertMatch({error, ambiguous, _},
                 nestd_s3:put_conditional(DeadCfg, "k", <<"x">>, none)),
    %% 50-way conditional-create race: exactly one applied.
    Results = parallel(50, fun(_I) ->
                    nestd_s3:put_conditional(Cfg, "race", <<"r">>, none)
                end),
    ?assertEqual(1, length([1 || {applied, _} <- Results])),
    ?assertEqual(49, length([1 || conflict <- Results])),
    %% Requests really were SigV4-signed.
    Auths = collect_s3_auths([]),
    ?assert(length(Auths) >= 10),
    ?assert(lists:all(
              fun(A) -> lists:prefix(
                          "AWS4-HMAC-SHA256 Credential=ak/", A)
              end, Auths)),
    gen_tcp:close(Listen),
    ok.

collect_s3_auths(Acc) ->
    receive {s3_req, _M, _P, Headers} ->
                collect_s3_auths(
                  [maps:get("authorization", Headers, "") | Acc])
    after 200 -> Acc
    end.

fake_s3_loop(Listen, Parent, State) ->
    case gen_tcp:accept(Listen, 30000) of
        {ok, Sock} ->
            State2 = fake_s3_conn(Sock, Parent, State),
            fake_s3_loop(Listen, Parent, State2);
        _ -> ok
    end.

fake_s3_conn(Sock, Parent, State) ->
    Result = (catch fake_s3_handle(Sock, Parent, State)),
    gen_tcp:close(Sock),
    case Result of
        M when is_map(M) -> M;
        _ -> State
    end.

fake_s3_handle(Sock, Parent, State) ->
    {Head, Rest} = recv_until(Sock, <<>>, <<"\r\n\r\n">>),
    [ReqLine | HeaderLines] = string:split(
                                binary_to_list(Head), "\r\n", all),
    [Method, Path, _Ver] = string:split(ReqLine, " ", all),
    Headers = maps:from_list(
                [{string:lowercase(string:trim(K)),
                  string:trim(V)}
                 || Line <- HeaderLines, Line =/= "",
                    [K, V] <- [string:split(Line, ":", all)]]),
    Len = case maps:get("content-length", Headers, "0") of
              S -> list_to_integer(S)
          end,
    Body = recv_exact(Sock, Len, Rest),
    Parent ! {s3_req, Method, Path, Headers},
    Key = case string:prefix(Path, "/bkt/") of
              nomatch -> Path;
              K -> K
          end,
    {Code, RespHeaders, RespBody, State2} =
        fake_s3_op(Method, Key, Headers, Body, State),
    Resp = ["HTTP/1.1 ", integer_to_list(Code), " X\r\n",
            [["ETag: ", E, "\r\n"] || E <- RespHeaders],
            "Content-Length: ", integer_to_list(byte_size(RespBody)),
            "\r\nConnection: close\r\n\r\n", RespBody],
    gen_tcp:send(Sock, Resp),
    State2.

fake_s3_op("PUT", "special/noetag", _H, _B, State) ->
    {200, [], <<>>, State};
fake_s3_op("PUT", "special/500", _H, _B, State) ->
    {500, [], <<>>, State};
fake_s3_op("PUT", "special/412", _H, _B, State) ->
    {412, [], <<>>, State};
fake_s3_op("PUT", Key, Headers, Body, State) ->
    Existing = maps:get(Key, State, none),
    IfNone = maps:get("if-none-match", Headers, none),
    IfMatch = maps:get("if-match", Headers, none),
    Conflict = (IfNone =:= "*" andalso Existing =/= none) orelse
               (IfMatch =/= none andalso
                (Existing =:= none orelse
                 element(1, Existing) =/= IfMatch)),
    case Conflict of
        true -> {412, [], <<>>, State};
        false ->
            Etag = "\"" ++ binary_to_list(
                             hex(crypto:hash(md5, Body))) ++ "\"",
            {200, [Etag], <<>>, State#{Key => {Etag, Body}}}
    end;
fake_s3_op("GET", Key, _H, _B, State) ->
    case maps:get(Key, State, none) of
        none -> {404, [], <<>>, State};
        {Etag, Body} -> {200, [Etag], Body, State}
    end;
fake_s3_op("HEAD", Key, _H, _B, State) ->
    case maps:get(Key, State, none) of
        none -> {404, [], <<>>, State};
        {Etag, _Body} -> {200, [Etag], <<>>, State}
    end;
fake_s3_op("DELETE", Key, _H, _B, State) ->
    {204, [], <<>>, maps:remove(Key, State)};
fake_s3_op(_M, _K, _H, _B, State) ->
    {400, [], <<>>, State}.

recv_until(Sock, Acc, Sep) ->
    case binary:split(Acc, Sep) of
        [Head, Rest] -> {Head, Rest};
        [_] ->
            case gen_tcp:recv(Sock, 0, 10000) of
                {ok, Data} ->
                    recv_until(Sock, <<Acc/binary, Data/binary>>, Sep);
                {error, E} -> error({recv_until, E})
            end
    end.

recv_exact(_Sock, Len, Buf) when byte_size(Buf) >= Len ->
    binary:part(Buf, 0, Len);
recv_exact(Sock, Len, Buf) ->
    case gen_tcp:recv(Sock, 0, 10000) of
        {ok, Data} -> recv_exact(Sock, Len, <<Buf/binary, Data/binary>>);
        {error, E} -> error({recv_exact, E})
    end.

%% ============================ workflow ============================

run_workflow() ->
    boot(),
    Sfx = uniq(),
    Id = fun(Cat, I) -> {sepb_wf, Sfx, Cat, I} end,
    %% 200 instances across five shapes.
    %% 80 plain step lists.
    [ok = nestd_workflow:start(Id(plain, I), [step_a, step_b, step_c])
     || I <- lists:seq(1, 80)],
    parallel_ok(20, fun(W) ->
        [begin [ok = nestd_workflow:step_done(Id(plain, I))
                || _ <- [1, 2, 3]]
         end || I <- lists:seq((W - 1) * 4 + 1, W * 4)],
        ok
    end),
    [begin W = nestd_workflow:status(Id(plain, I)),
           ?assertEqual(completed, maps:get(status, W)),
           ?assertEqual([step_a, step_b, step_c], maps:get(done, W))
     end || I <- lists:seq(1, 80)],
    %% 40 wait_event with wrong-name buffering first.
    [begin ok = nestd_workflow:start(Id(wait, I),
                                     [pre, {wait_event, go}, post]),
           ok = nestd_workflow:step_done(Id(wait, I))
     end || I <- lists:seq(1, 40)],
    [wait_wf(Id(wait, I), waiting, 5000) || I <- lists:seq(1, 40)],
    [begin ?assertEqual({error, waiting_for_event},
                        nestd_workflow:step_done(Id(wait, I))),
           ?assertEqual({ok, buffered},
                        nestd_workflow:signal(Id(wait, I), other, x)),
           ?assertEqual(waiting, wf_status(Id(wait, I))),
           ok = nestd_workflow:signal(Id(wait, I), go, I),
           ok = nestd_workflow:step_done(Id(wait, I)),
           W = nestd_workflow:status(Id(wait, I)),
           ?assertEqual(completed, maps:get(status, W)),
           ?assert(lists:member({event, go, I}, maps:get(done, W)))
     end || I <- lists:seq(1, 40)],
    %% 30 early signals consumed when the wait is reached.
    [begin ok = nestd_workflow:start(Id(early, I),
                                     [pre, {wait_event, go}, post]),
           ?assertEqual({ok, buffered},
                        nestd_workflow:event(Id(early, I), go, I)),
           ok = nestd_workflow:step_done(Id(early, I))
     end || I <- lists:seq(1, 30)],
    [begin wait_until(
             fun() -> maps:get(steps, nestd_workflow:status(
                                        Id(early, I))) =:= [post]
             end, 5000, early_advance),
           ok = nestd_workflow:step_done(Id(early, I)),
           ?assertEqual(completed, wf_status(Id(early, I)))
     end || I <- lists:seq(1, 30)],
    %% 30 sleep steps.
    [begin ok = nestd_workflow:start(Id(sleep, I),
                                     [pre, {sleep, 2500}, post]),
           ok = nestd_workflow:step_done(Id(sleep, I))
     end || I <- lists:seq(1, 30)],
    [wait_wf(Id(sleep, I), sleeping, 5000) || I <- lists:seq(1, 30)],
    [?assertEqual({error, sleeping},
                  nestd_workflow:step_done(Id(sleep, I)))
     || I <- lists:seq(1, 30)],
    [begin wait_wf(Id(sleep, I), running, 10000),
           ok = nestd_workflow:step_done(Id(sleep, I)),
           ?assertEqual(completed, wf_status(Id(sleep, I)))
     end || I <- lists:seq(1, 30)],
    %% 20 wait_event timeouts.
    [ok = nestd_workflow:start(Id(timeout, I),
                               [{wait_event, never, 80}, post])
     || I <- lists:seq(1, 20)],
    [begin wait_until(
             fun() -> lists:member(
                        {event_timeout, never},
                        maps:get(done, nestd_workflow:status(
                                         Id(timeout, I))))
             end, 5000, wf_timeout),
           ok = nestd_workflow:step_done(Id(timeout, I)),
           ?assertEqual(completed, wf_status(Id(timeout, I)))
     end || I <- lists:seq(1, 20)],
    %% Errors and edge shapes.
    ?assertEqual(not_found, nestd_workflow:status(Id(nope, 1))),
    ?assertEqual({error, unknown},
                 nestd_workflow:step_done(Id(nope, 1))),
    ?assertEqual({error, unknown},
                 nestd_workflow:signal(Id(nope, 1), go, x)),
    ?assertEqual({error, completed},
                 nestd_workflow:step_done(Id(plain, 1))),
    ?assertEqual({error, completed},
                 nestd_workflow:signal(Id(plain, 1), go, x)),
    ?assertMatch({error, {invalid_steps, _}},
                 nestd_workflow:start(Id(bad, 1), not_a_list)),
    ok = nestd_workflow:start(Id(empty, 1), []),
    wait_wf(Id(empty, 1), completed, 5000),
    ok = nestd_workflow:start(Id(sleep0, 1), [{sleep, 0}, post]),
    wait_until(fun() -> maps:get(steps, nestd_workflow:status(
                                          Id(sleep0, 1))) =:= [post]
               end, 5000, sleep0),
    ok = nestd_workflow:step_done(Id(sleep0, 1)),
    ok = nestd_workflow:start(Id(badsleep, 1), [{sleep, -1}, post]),
    wait_wf(Id(badsleep, 1), failed, 5000),
    ?assertEqual({error, failed},
                 nestd_workflow:signal(Id(badsleep, 1), go, x)),
    ok = nestd_workflow:start(Id(badwait, 1),
                              [{wait_event, go, -5}, post]),
    wait_wf(Id(badwait, 1), failed, 5000),
    %% Concurrent step_done on one workflow: every step once.
    ConcId = Id(conc, 1),
    ok = nestd_workflow:start(ConcId,
                              [{step, I} || I <- lists:seq(1, 20)]),
    parallel_ok(20, fun(_W) ->
                        ok = nestd_workflow:step_done(ConcId), ok
                    end),
    wait_wf(ConcId, completed, 5000),
    ?assertEqual(20, length(maps:get(done,
                                     nestd_workflow:status(ConcId)))),
    %% Concurrent signals for one wait: exactly one consumed.
    SigId = Id(sigconc, 1),
    ok = nestd_workflow:start(SigId, [{wait_event, go}, post]),
    wait_wf(SigId, waiting, 5000),
    SigResults = parallel(20, fun(I) ->
                                  nestd_workflow:signal(SigId, go, I)
                              end),
    ?assertEqual(1, length([1 || ok <- SigResults])),
    ?assertEqual(19, length([1 || R <- SigResults,
                                  R =:= {ok, buffered} orelse
                                  R =:= {error, completed}])),
    ok = nestd_workflow:step_done(SigId),
    ?assertEqual(completed, wf_status(SigId)),
    ?assertEqual(1, length([1 || {event, go, _} <-
                                  maps:get(done,
                                           nestd_workflow:status(
                                             SigId))])),
    %% Restart mid-flight: running / sleeping / waiting /
    %% waiting-with-timeout all resume (timers re-armed from
    %% persisted deadlines).
    [begin ok = nestd_workflow:start(Id(running, I), [a, b]),
           ok = nestd_workflow:step_done(Id(running, I))
     end || I <- lists:seq(1, 10)],
    [begin ok = nestd_workflow:start(Id(rsleep, I),
                                     [{sleep, 700}, post])
     end || I <- lists:seq(1, 10)],
    [ok = nestd_workflow:start(Id(rwait, I), [{wait_event, go}, post])
     || I <- lists:seq(1, 10)],
    [ok = nestd_workflow:start(Id(rtimeout, I),
                               [{wait_event, never, 700}, post])
     || I <- lists:seq(1, 10)],
    [wait_wf(Id(rsleep, I), sleeping, 5000) || I <- lists:seq(1, 10)],
    [wait_wf(Id(rwait, I), waiting, 5000) || I <- lists:seq(1, 10)],
    [wait_wf(Id(rtimeout, I), waiting, 5000) || I <- lists:seq(1, 10)],
    restart(),
    [begin ?assertEqual([b], maps:get(steps, nestd_workflow:status(
                                                Id(running, I)))),
           ok = nestd_workflow:step_done(Id(running, I)),
           ?assertEqual(completed, wf_status(Id(running, I)))
     end || I <- lists:seq(1, 10)],
    [begin wait_until(
             fun() -> maps:get(steps, nestd_workflow:status(
                                        Id(rsleep, I))) =:= [post]
                        andalso wf_status(Id(rsleep, I)) =:= running
             end, 8000, restart_sleep_wake),
           ok = nestd_workflow:step_done(Id(rsleep, I)),
           ?assertEqual(completed, wf_status(Id(rsleep, I)))
     end || I <- lists:seq(1, 10)],
    [begin ?assertEqual(waiting, wf_status(Id(rwait, I))),
           ok = nestd_workflow:signal(Id(rwait, I), go, I),
           ok = nestd_workflow:step_done(Id(rwait, I)),
           ?assertEqual(completed, wf_status(Id(rwait, I)))
     end || I <- lists:seq(1, 10)],
    [begin wait_until(
             fun() -> lists:member(
                        {event_timeout, never},
                        maps:get(done, nestd_workflow:status(
                                         Id(rtimeout, I))))
             end, 8000, restart_wait_timeout),
           ok = nestd_workflow:step_done(Id(rtimeout, I)),
           ?assertEqual(completed, wf_status(Id(rtimeout, I)))
     end || I <- lists:seq(1, 10)],
    %% Completed workflows survive restart too.
    ?assertEqual(completed, wf_status(Id(plain, 1))),
    %% Corrupt state file: boot fails typed, no silent empty
    %% resurrection; restoring the bytes recovers everything.
    StatePath = filename:join([nestd_store:dir(), "workflows",
                               "state"]),
    {ok, GoodBytes} = file:read_file(StatePath),
    ok = file:write_file(StatePath, <<"garbage-not-a-term">>),
    restart_expect_fail(),
    ok = file:write_file(StatePath, GoodBytes),
    restart(),
    ?assertEqual(completed, wf_status(Id(plain, 1))),
    %% Wrong-shape state is also a typed boot failure.
    {ok, _} = nestd_store:put("workflows/state", not_a_map),
    restart_expect_fail(),
    ok = file:write_file(StatePath, GoodBytes),
    restart(),
    ?assertEqual(completed, wf_status(Id(plain, 1))),
    finish("workflow",
           "instances=200 restart_midflight=40 corrupt=boot_fail").

wf_status(Id) -> maps:get(status, nestd_workflow:status(Id)).

wait_wf(Id, Status, Timeout) ->
    wait_until(fun() -> wf_status(Id) =:= Status end,
               Timeout, {wf, Id, Status}).

%% ============================ cron / alarm / waker ============================

run_cron() ->
    boot(),
    Sfx = uniq(),
    cron_expr_checks(),
    Class = "sepcron" ++ Sfx,
    %% 120 interval jobs + 80 expr jobs, distinct cells.
    [ok = nestd_cron:add({sepb_cron, Sfx, int, I},
                         100 + (I rem 5) * 50, Class,
                         "int" ++ integer_to_list(I), <<"tick">>)
     || I <- lists:seq(1, 120)],
    [ok = nestd_cron:add_expr({sepb_cron, Sfx, expr, I},
                              "* * * * *", Class,
                              "expr" ++ integer_to_list(I), <<"tick">>)
     || I <- lists:seq(1, 80)],
    Listed = nestd_cron:list(),
    ?assert(length(Listed) >= 200),
    [?assert(lists:member({sepb_cron, Sfx, int, I}, Listed))
     || I <- lists:seq(1, 5)],
    wait_until(fun() ->
                   lists:all(
                     fun(I) -> cell_count(Class, "int" ++
                                                  integer_to_list(I))
                                   >= 1 end,
                     lists:seq(1, 120))
               end, 20000, cron_interval_fire),
    wait_until(fun() ->
                   lists:all(
                     fun(I) -> cell_count(Class, "expr" ++
                                                  integer_to_list(I))
                                   >= 1 end,
                     lists:seq(1, 80))
               end, 20000, cron_expr_fire),
    %% Expr jobs fire at most once per minute: counts stay tiny
    %% (1, or 2 if a minute boundary crossed during the wait).
    ExprCounts = [cell_count(Class, "expr" ++ integer_to_list(I))
                  || I <- lists:seq(1, 80)],
    ?assert(lists:all(fun(C) -> C >= 1 andalso C =< 2 end,
                      ExprCounts)),
    %% Tick sends are serialized through the cron server, so
    %% poll for the second round instead of a fixed sleep.
    wait_until(fun() ->
                   lists:sum([cell_count(Class, "int" ++
                                                  integer_to_list(I))
                              || I <- lists:seq(1, 120)]) >= 240
               end, 60000, cron_interval_second_round),
    %% Remove half: removed cells freeze, the rest keep firing.
    [ok = nestd_cron:remove({sepb_cron, Sfx, int, I})
     || I <- lists:seq(1, 60)],
    [ok = nestd_cron:remove({sepb_cron, Sfx, expr, I})
     || I <- lists:seq(1, 40)],
    ?assertEqual(length(Listed) - 100, length(nestd_cron:list())),
    Frozen = [{I, cell_count(Class, "int" ++ integer_to_list(I))}
              || I <- lists:seq(1, 60)],
    KeptBefore = cell_count(Class, "int61"),
    timer:sleep(900),
    [?assertEqual(C, cell_count(Class, "int" ++ integer_to_list(I)))
     || {I, C} <- Frozen],
    wait_until(fun() -> cell_count(Class, "int61") > KeptBefore end,
               20000, cron_kept_still_fires),
    %% Invalid jobs + duplicate-id replacement + remove unknown.
    [?assertMatch({error, {invalid_interval_ms, _}},
                  nestd_cron:add({sepb_cron, Sfx, bad, I}, Ms,
                                 Class, "x", <<"t">>))
     || {I, Ms} <- [{1, 0}, {2, -5}, {3, 1.5}, {4, "100"}]],
    [?assertMatch({error, _},
                  nestd_cron:add_expr({sepb_cron, Sfx, badexpr, I},
                                      Expr, Class, "x", <<"t">>))
     || {I, Expr} <- [{1, "nope"}, {2, "61 * * * *"},
                      {3, "* * * *"}]],
    ok = nestd_cron:remove({sepb_cron, Sfx, never_existed}),
    DupId = {sepb_cron, Sfx, dup},
    ok = nestd_cron:add(DupId, 60000, Class, "dupold", <<"t">>),
    Before = length(nestd_cron:list()),
    ok = nestd_cron:add(DupId, 100, Class, "dupnew", <<"t">>),
    ?assertEqual(Before, length(nestd_cron:list())),
    wait_until(fun() -> cell_count(Class, "dupnew") >= 1 end,
               10000, cron_dup_replace),
    ?assertEqual(0, cell_count(Class, "dupold")),
    ok = nestd_cron:remove(DupId),
    alarm_checks(Sfx),
    %% Restart: cron entries are in-memory (gone, re-add works);
    %% due alarm hints are durable and fire after restart.
    AClass = "sepalarm" ++ Sfx,
    DueAt = erlang:system_time(millisecond) + 600,
    [ok = nestd_waker:set_hint(AClass, "due" ++ integer_to_list(I),
                               DueAt, <<"due">>)
     || I <- lists:seq(1, 20)],
    FutureAt = erlang:system_time(millisecond) + 3600000,
    [ok = nestd_waker:set_hint(AClass, "future" ++ integer_to_list(I),
                               FutureAt, <<"future">>)
     || I <- lists:seq(1, 5)],
    restart(),
    ?assertEqual([], nestd_cron:list()),
    timer:sleep(900),
    {ok, _Fired} = nestd_waker:scan_now(),
    [wait_until(fun() -> cell_count(AClass, "due" ++
                                            integer_to_list(I)) =:= 1
                end, 10000, alarm_due_after_restart)
     || I <- lists:seq(1, 20)],
    HintsAfter = nestd_waker:hints(),
    [?assert(lists:member("alarms/" ++ AClass ++ "/future" ++
                           integer_to_list(I), HintsAfter))
     || I <- lists:seq(1, 5)],
    [?assert(not lists:member("alarms/" ++ AClass ++ "/due" ++
                               integer_to_list(I), HintsAfter))
     || I <- lists:seq(1, 20)],
    [ok = nestd_waker:delete_hint(AClass, "future" ++
                                          integer_to_list(I))
     || I <- lists:seq(1, 5)],
    %% Re-added cron jobs fire after restart.
    [ok = nestd_cron:add({sepb_cron, Sfx, post, I}, 100, Class,
                         "post" ++ integer_to_list(I), <<"tick">>)
     || I <- lists:seq(1, 20)],
    wait_until(fun() ->
                   lists:all(
                     fun(I) -> cell_count(Class, "post" ++
                                                  integer_to_list(I))
                                   >= 1 end,
                     lists:seq(1, 20))
               end, 15000, cron_post_restart),
    [ok = nestd_cron:remove({sepb_cron, Sfx, post, I})
     || I <- lists:seq(1, 20)],
    waker_corrupt_checks(Sfx),
    finish("cron",
           "jobs=200 expr_next=ok alarms=100+20restart "
           "corrupt=hint+index").

cron_expr_checks() ->
    Next = fun(Expr, From) -> nestd_cron_expr:next_after(Expr, From) end,
    ?assertEqual({ok, {{2026, 12, 23}, {0, 0, 0}}},
                 Next("0 0 * * *", {{2026, 12, 22}, {0, 0, 0}})),
    ?assertEqual({ok, {{2026, 12, 22}, {10, 15, 0}}},
                 Next("*/15 * * * *", {{2026, 12, 22}, {10, 7, 30}})),
    %% 2026-12-25 is a Friday; next weekday 09:30 is Mon 28th.
    ?assertEqual({ok, {{2026, 12, 28}, {9, 30, 0}}},
                 Next("30 9 * * MON-FRI", {{2026, 12, 25}, {10, 0, 0}})),
    ?assertEqual({ok, {{2028, 2, 29}, {0, 0, 0}}},
                 Next("0 0 29 2 *", {{2027, 3, 1}, {0, 0, 0}})),
    ?assertEqual({ok, {{2027, 1, 1}, {0, 0, 0}}},
                 Next("0 0 1 JAN *", {{2026, 6, 15}, {0, 0, 0}})),
    %% 2026-12-22 is a Tuesday; next Sunday is the 27th.
    ?assertEqual({ok, {{2026, 12, 27}, {12, 0, 0}}},
                 Next("0 12 * * SUN", {{2026, 12, 22}, {0, 0, 0}})),
    ?assertEqual({ok, {{2026, 12, 27}, {0, 0, 0}}},
                 Next("0 0 * * 7", {{2026, 12, 26}, {0, 0, 0}})),
    ?assertEqual({ok, {{2027, 1, 1}, {0, 0, 0}}},
                 Next("0 0 1 1 *", {{2026, 12, 31}, {23, 59, 0}})),
    ?assertEqual({ok, {{2026, 12, 22}, {9, 0, 0}}},
                 Next("0 9,17 * * *", {{2026, 12, 22}, {8, 0, 0}})),
    ?assertEqual({ok, {{2026, 12, 22}, {17, 0, 0}}},
                 Next("0 9,17 * * *", {{2026, 12, 22}, {9, 0, 0}})),
    ?assertEqual({ok, {{2026, 12, 22}, {10, 10, 0}}},
                 Next("5-25/5 * * * *", {{2026, 12, 22}, {10, 7, 0}})),
    ?assertMatch({error, no_occurrence},
                 Next("0 0 31 2 *", {{2026, 1, 1}, {0, 0, 0}})),
    %% dom/dow OR semantics when both restricted.
    ?assert(nestd_cron_expr:matches("0 0 13 * FRI",
                                    {{2026, 12, 25}, {0, 0, 0}})),
    ?assert(nestd_cron_expr:matches("0 0 13 * FRI",
                                    {{2027, 1, 13}, {0, 0, 0}})),
    ?assert(not nestd_cron_expr:matches("0 0 13 * FRI",
                                        {{2026, 12, 24}, {0, 0, 0}})),
    ?assert(nestd_cron_expr:matches("0 9 * jan mon",
                                    {{2027, 1, 4}, {9, 0, 0}})),
    ?assert(not nestd_cron_expr:matches("0 9 * * *",
                                        {{2026, 12, 22}, {9, 1, 0}})),
    ?assert(not nestd_cron_expr:matches("garbage",
                                        {{2026, 12, 22}, {9, 0, 0}})),
    %% Parse shapes + invalid expressions.
    {ok, Parsed} = nestd_cron_expr:parse("*/5 9-17 1,15 JAN-MAR MON-FRI"),
    ?assertEqual([0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55],
                 maps:get(minute, Parsed)),
    ?assertEqual([1, 2, 3, 4, 5], maps:get(dow, Parsed)),
    [?assertMatch({error, _}, nestd_cron_expr:parse(Expr))
     || Expr <- ["", "* * * *", "* * * * * *", "61 * * * *",
                 "* 24 * * *", "0 0 32 1 *", "0 0 * 13 *",
                 "0 0 * * 8", "*/0 * * * *", "5-2 * * * *",
                 "a b c d e", "0 0 * FOO *", "0 0 * * FUNDAY",
                 "1,,2 * * * *", "1/2/3 * * * *", "-1 * * * *",
                 "0 0 0 * *", "0 0 * 0 *"]],
    ok.

alarm_checks(Sfx) ->
    AClass = "sepalarm" ++ Sfx,
    ?assertMatch({error, {invalid_alarm_ms, -5}},
                 nestd_waker:set_hint(AClass, "x", -5, <<"m">>)),
    ?assertMatch({error, {invalid_alarm_target, _}},
                 nestd_waker:set_hint("a/b", "x", 0, <<"m">>)),
    ?assertMatch({error, {invalid_alarm_target, _}},
                 nestd_waker:set_hint(AClass, "a/b", 0, <<"m">>)),
    ?assertMatch({error, {invalid_alarm_ms, -1}},
                 nestd_router:set_alarm(AClass, "x", -1)),
    %% 100 future hints: listed, scan fires none, delete half.
    FutureAt = erlang:system_time(millisecond) + 3600000,
    [ok = nestd_waker:set_hint(AClass, "fut" ++ integer_to_list(I),
                               FutureAt, <<"f">>)
     || I <- lists:seq(1, 100)],
    Hints = nestd_waker:hints(),
    ?assert(not lists:member("alarms/index", Hints)),
    [?assert(lists:member("alarms/" ++ AClass ++ "/fut" ++
                           integer_to_list(I), Hints))
     || I <- lists:seq(1, 100)],
    {ok, 0} = nestd_waker:scan_now(),
    [ok = nestd_waker:delete_hint(AClass, "fut" ++ integer_to_list(I))
     || I <- lists:seq(1, 50)],
    Hints2 = nestd_waker:hints(),
    ?assertEqual(50, length([1 || I <- lists:seq(1, 100),
                                  lists:member(
                                    "alarms/" ++ AClass ++ "/fut" ++
                                    integer_to_list(I), Hints2)])),
    [ok = nestd_waker:delete_hint(AClass, "fut" ++ integer_to_list(I))
     || I <- lists:seq(51, 100)],
    %% 50 due hints fire exactly once.
    Past = erlang:system_time(millisecond) - 1000,
    [ok = nestd_waker:set_hint(AClass, "wake" ++ integer_to_list(I),
                               Past, <<"wake">>)
     || I <- lists:seq(1, 50)],
    {ok, _} = nestd_waker:scan_now(),
    [wait_until(fun() -> cell_count(AClass, "wake" ++
                                            integer_to_list(I)) =:= 1
                end, 10000, alarm_due_fire)
     || I <- lists:seq(1, 50)],
    {ok, 0} = nestd_waker:scan_now(),
    [?assertEqual([<<"wake">>],
                  cell_messages(AClass, "wake" ++ integer_to_list(I)))
     || I <- lists:seq(1, 5)],
    %% Redelivery of the same delivery id dedups: resident cell
    %% keeps the hint, after shed the waker refires it and the
    %% cell count does not move.
    ok = nestd_waker:set_hint(AClass, "wake1", Past, <<"wake">>),
    {ok, 0} = nestd_waker:scan_now(),
    ?assert(lists:member("alarms/" ++ AClass ++ "/wake1",
                         nestd_waker:hints())),
    {ok, 1} = nestd_router:shed(AClass, "wake1"),
    %% Deadline scan (set_hint) may fire before this manual scan.
    {ok, _} = nestd_waker:scan_now(),
    wait_until(fun() -> not lists:member(
                          "alarms/" ++ AClass ++ "/wake1",
                          nestd_waker:hints()) end, 10000, wake1_refire),
    ?assertEqual(1, cell_count(AClass, "wake1")),
    ?assert(not lists:member("alarms/" ++ AClass ++ "/wake1",
                             nestd_waker:hints())),
    %% Router alarm on a resident cell: message appended, hint
    %% cleaned up by the firing cell.
    {ok, _} = nestd_router:send(AClass, "resident", <<"hi">>),
    ok = nestd_router:set_alarm(AClass, "resident", 150),
    wait_until(fun() -> lists:member(<<"alarm">>,
                                     cell_messages(AClass,
                                                   "resident"))
               end, 10000, resident_alarm),
    ?assertEqual(1, cell_count(AClass, "resident")),
    wait_until(fun() -> not lists:member(
                           "alarms/" ++ AClass ++ "/resident",
                           nestd_waker:hints())
               end, 10000, resident_hint_cleaned),
    %% Router alarm + shed before due: waker wakes the cell.
    {ok, _} = nestd_router:send(AClass, "shedwake", <<"hi">>),
    ok = nestd_router:set_alarm(AClass, "shedwake", 250),
    {ok, 1} = nestd_router:shed(AClass, "shedwake"),
    wait_until(fun() -> cell_count(AClass, "shedwake") =:= 2 end,
               10000, shed_alarm_wake),
    ?assert(lists:member(<<"alarm">>,
                         cell_messages(AClass, "shedwake"))),
    ok.

waker_corrupt_checks(Sfx) ->
    AClass = "sepalarm" ++ Sfx,
    Past = erlang:system_time(millisecond) - 1000,
    %% Corrupt hint file: scan skips it, other due hints fire.
    ok = nestd_waker:set_hint(AClass, "corrupt1",
                              Past + 3600000, <<"x">>),
    CorruptPath = filename:join([nestd_store:dir(), "alarms",
                                 AClass, "corrupt1"]),
    ok = file:write_file(CorruptPath, <<"garbage">>),
    ok = nestd_waker:set_hint(AClass, "gooddue", Past, <<"good">>),
    {ok, _} = nestd_waker:scan_now(),
    wait_until(fun() -> cell_count(AClass, "gooddue") =:= 1 end,
               10000, corrupt_hint_skipped),
    ok = nestd_waker:delete_hint(AClass, "corrupt1"),
    %% Corrupt index: next set_hint repairs it (bucket mode has
    %% no list fallback, so a stuck index would lose hints).
    IndexPath = filename:join([nestd_store:dir(), "alarms", "index"]),
    ok = file:write_file(IndexPath, <<"garbage">>),
    ok = nestd_waker:set_hint(AClass, "afterindex", Past, <<"ai">>),
    {ok, _V, Keys} = nestd_fleet:store_get("alarms/index"),
    ?assert(is_list(Keys)),
    ?assert(lists:member("alarms/" ++ AClass ++ "/afterindex", Keys)),
    {ok, _} = nestd_waker:scan_now(),
    wait_until(fun() -> cell_count(AClass, "afterindex") =:= 1 end,
               10000, corrupt_index_repaired),
    ok.

%% ============================ pubsub ============================

run_pubsub() ->
    boot(),
    Sfx = uniq(),
    Topic = "sepb-room-" ++ Sfx,
    %% Self subscribe/publish/unsubscribe + empty topic.
    ?assertEqual([], nestd_pubsub:presence(Topic ++ "-empty")),
    ?assertEqual({ok, 0}, nestd_pubsub:publish(Topic ++ "-empty", x)),
    ok = nestd_pubsub:subscribe(Topic ++ "-self"),
    ok = nestd_pubsub:subscribe(Topic ++ "-self"),
    ?assertEqual([self()], nestd_pubsub:presence(Topic ++ "-self")),
    ?assertEqual({ok, 1}, nestd_pubsub:publish(Topic ++ "-self", hi)),
    receive {nestd_pubsub, _, hi} -> bump()
    after 5000 -> error(pubsub_self_timeout) end,
    receive {nestd_pubsub, _, hi} -> error(pubsub_self_duplicate)
    after 200 -> bump() end,
    ok = nestd_pubsub:unsubscribe(Topic ++ "-self"),
    ok = nestd_pubsub:unsubscribe(Topic ++ "-self"),
    ?assertEqual([], nestd_pubsub:presence(Topic ++ "-self")),
    %% 500 subscribers, 50 ordered publishes (25k deliveries).
    Subs = [spawn_sub(Topic) || _ <- lists:seq(1, 500)],
    collect_ready(500),
    Presence = nestd_pubsub:presence(Topic),
    ?assertEqual(500, length(Presence)),
    ?assertEqual(lists:sort(Subs), lists:sort(Presence)),
    [?assertEqual({ok, 500}, nestd_pubsub:publish(Topic, Seq))
     || Seq <- lists:seq(1, 50)],
    Expected = [{Topic, Seq} || Seq <- lists:seq(1, 50)],
    [?assertEqual(Expected, sub_cmd(P, report)) || P <- Subs],
    %% Unsubscribe 200: only the remaining 300 receive.
    {Unsub, Rest1} = lists:split(200, Subs),
    [ok = sub_cmd(P, {unsubscribe, Topic}) || P <- Unsub],
    ?assertEqual(300, length(nestd_pubsub:presence(Topic))),
    ?assertEqual({ok, 300}, nestd_pubsub:publish(Topic, after_unsub)),
    [?assertEqual([{Topic, after_unsub}], sub_cmd(P, report))
     || P <- Rest1],
    [?assertEqual([], sub_cmd(P, report)) || P <- Unsub],
    %% Kill 100: pg presence drops them without unsubscribe.
    {Killed, Rest2} = lists:split(100, Rest1),
    [exit(P, kill) || P <- Killed],
    wait_until(fun() -> length(nestd_pubsub:presence(Topic)) =:= 200
               end, 10000, pubsub_presence_after_kill),
    ?assertEqual({ok, 200}, nestd_pubsub:publish(Topic, after_kill)),
    [?assertEqual([{Topic, after_kill}], sub_cmd(P, report))
     || P <- Rest2],
    %% Duplicate subscribe is idempotent (presence + delivery).
    [Dup | _] = Rest2,
    ok = sub_cmd(Dup, {subscribe, Topic}),
    ok = sub_cmd(Dup, {subscribe, Topic}),
    ?assertEqual(200, length(nestd_pubsub:presence(Topic))),
    ?assertEqual({ok, 200}, nestd_pubsub:publish(Topic, dup_check)),
    ?assertEqual([{Topic, dup_check}], sub_cmd(Dup, report)),
    [sub_cmd(P, report) || P <- tl(Rest2)],
    ok = sub_cmd(Dup, {unsubscribe, Topic}),
    ok = sub_cmd(Dup, {unsubscribe, Topic}),
    ?assertEqual(199, length(nestd_pubsub:presence(Topic))),
    %% Multi-topic isolation: 100 procs, 50 topics, each topic
    %% has exactly 10 subs, each proc is on exactly 5 topics.
    Multi = lists:sublist(Rest2, 100),
    Topics = ["sepb-t" ++ integer_to_list(T) ++ "-" ++ Sfx
              || T <- lists:seq(0, 49)],
    [begin [ok = sub_cmd(P, {subscribe, lists:nth(T + 1, Topics)})
            || T <- lists:seq(0, 49), (Idx + T) rem 10 =:= 0]
     end || {Idx, P} <- lists:zip(lists:seq(0, 99), Multi)],
    [?assertEqual(10, length(nestd_pubsub:presence(T)))
     || T <- Topics],
    [?assertEqual({ok, 10}, nestd_pubsub:publish(T, {topic_msg, T}))
     || T <- Topics],
    [begin Got = lists:sort([T || {T, {topic_msg, T}} <-
                                   sub_cmd(P, report)]),
           Want = lists:sort([lists:nth(T + 1, Topics)
                              || T <- lists:seq(0, 49),
                                 (Idx + T) rem 10 =:= 0]),
           ?assertEqual(Want, Got)
     end || {Idx, P} <- lists:zip(lists:seq(0, 99), Multi)],
    %% Restart: subscriptions do not survive (pg scope is
    %% process-local); re-subscribing works immediately.
    restart(),
    ?assertEqual([], nestd_pubsub:presence(Topic)),
    ?assertEqual({ok, 0}, nestd_pubsub:publish(Topic, after_restart)),
    Resub = lists:sublist(Rest2, 50),
    [ok = sub_cmd(P, {subscribe, Topic}) || P <- Resub],
    ?assertEqual(50, length(nestd_pubsub:presence(Topic))),
    ?assertEqual({ok, 50}, nestd_pubsub:publish(Topic, back)),
    [?assertEqual([{Topic, back}], sub_cmd(P, report)) || P <- Resub],
    [exit(P, kill) || P <- Subs, is_process_alive(P)],
    finish("pubsub",
           "subs=500 publishes=50 deliveries=25000 topics=50 "
           "restart=resubscribe").

spawn_sub(Topic) ->
    Parent = self(),
    spawn(fun() ->
              ok = nestd_pubsub:subscribe(Topic),
              Parent ! {sub_ready, self()},
              sub_loop([])
          end).

collect_ready(0) -> ok;
collect_ready(N) ->
    receive {sub_ready, _} -> collect_ready(N - 1)
    after 30000 -> error({sub_ready_timeout, N}) end.

sub_loop(Msgs) ->
    receive
        {nestd_pubsub, Topic, Msg} ->
            sub_loop([{Topic, Msg} | Msgs]);
        {cmd, From, Ref, {subscribe, Topic}} ->
            From ! {Ref, nestd_pubsub:subscribe(Topic)},
            sub_loop(Msgs);
        {cmd, From, Ref, {unsubscribe, Topic}} ->
            From ! {Ref, nestd_pubsub:unsubscribe(Topic)},
            sub_loop(Msgs);
        {cmd, From, Ref, report} ->
            From ! {Ref, lists:reverse(Msgs)},
            sub_loop([])
    end.

sub_cmd(Pid, Action) ->
    Ref = make_ref(),
    Pid ! {cmd, self(), Ref, Action},
    receive {Ref, Reply} -> Reply
    after 30000 -> error({sub_cmd_timeout, Pid, Action}) end.

%% ============================ rpc ============================

run_rpc() ->
    boot(),
    Sfx = uniq(),
    Class = "seprpc" ++ Sfx,
    Class2 = "seprpc2" ++ Sfx,
    Bindings = #{"agents" => Class, "agents2" => Class2},
    application:set_env(nestd, rpc_bindings, Bindings,
                        [{persistent, true}]),
    ?assertEqual(Bindings, nestd_rpc:bindings()),
    Cell = fun(I) -> "rpc" ++ integer_to_list(I) end,
    %% 1000 calls, 25 workers, 20 cells => exactly 50 per cell.
    parallel_ok(25, fun(W) ->
        [begin G = (W - 1) * 40 + J - 1,
               {ok, S} = nestd_rpc:call("agents", Cell(G rem 20),
                                        <<G:32>>),
               true = is_map(S)
         end || J <- lists:seq(1, 40)],
        ok
    end),
    [begin ?assertEqual(50, cell_count(Class, Cell(I))),
           ?assertEqual(50, length(cell_messages(Class, Cell(I))))
     end || I <- lists:seq(0, 19)],
    %% call/3, call_cell/3, call/4 and binding class isolation.
    {ok, S1} = nestd_rpc:call("agents", "solo", <<"one">>),
    ?assertEqual(1, maps:get(count, S1)),
    {ok, S2} = nestd_rpc:call_cell(Class, "solo", <<"two">>),
    ?assertEqual(2, maps:get(count, S2)),
    {ok, S3} = nestd_rpc:call("agents", "solo", <<"three">>, 5000),
    ?assertEqual(3, maps:get(count, S3)),
    {ok, S4} = nestd_rpc:call("agents2", "solo", <<"other">>),
    ?assertEqual(1, maps:get(count, S4)),
    ?assertEqual(3, cell_count(Class, "solo")),
    ?assertEqual(1, cell_count(Class2, "solo")),
    %% Message terms of many shapes round-trip into the cell.
    [begin {ok, _} = nestd_rpc:call("agents", "shapes", Msg)
     end || Msg <- [<<"bin">>, "string", 42, 3.5, {tuple, 1},
                    #{k => v}, [1, 2, 3], an_atom]],
    ?assertEqual(8, cell_count(Class, "shapes")),
    %% Unknown bindings: 100 errors, no cell created.
    Unknown = parallel(20, fun(_W) ->
                    [nestd_rpc:call("nope", "x", <<"y">>)
                     || _ <- lists:seq(1, 5)]
                end),
    ?assertEqual(100, length([1 || Rs <- Unknown, R <- Rs,
                                   R =:= {error,
                                          {unknown_binding,
                                           "nope"}}])),
    ?assertMatch({error, {unknown_binding, _}},
                 nestd_rpc:call(an_atom_binding, "x", <<"y">>)),
    %% Invalid timeouts are typed errors, never timeout_value
    %% crashes in the caller.
    [?assertEqual({error, {invalid_timeout, T}},
                  nestd_rpc:call("agents", "solo", <<"x">>, T))
     || T <- [-1, -1000, 1.5, "100", infinity]],
    [?assertEqual({error, {invalid_timeout, T}},
                  nestd_rpc:call_cell(Class, "solo", <<"x">>, T))
     || T <- [-1, 2.5]],
    %% Bad targets are typed errors.
    ?assertMatch({error, _},
                 nestd_rpc:call("agents", "../evil", <<"x">>, 5000)),
    ?assertMatch({error, _},
                 nestd_rpc:call_cell("../evil", "x", <<"y">>, 5000)),
    ?assertMatch({error, _},
                 nestd_rpc:call_cell(Class, "", <<"y">>, 5000)),
    %% Timeout against a suspended cell: caller gets
    %% {error, timeout}; the queued call still lands after
    %% resume (timeout does not cancel the cell message).
    {ok, _} = nestd_rpc:call("agents", "blocked", <<"first">>),
    [{_, BlockedPid, _}] = ets:lookup(nestd_router_reg,
                                   {"default", Class, "blocked"}),
    true = erlang:suspend_process(BlockedPid),
    TimeoutResult = (catch nestd_rpc:call("agents", "blocked",
                                          <<"second">>, 150)),
    true = erlang:resume_process(BlockedPid),
    ?assertEqual({error, timeout}, TimeoutResult),
    wait_until(fun() -> cell_count(Class, "blocked") =:= 2 end,
               10000, rpc_queued_call_lands),
    flush_rpc_late(),
    %% Concurrent calls to one cell serialize exactly.
    Before = cell_count(Class, "solo"),
    parallel_ok(20, fun(_W) ->
        [{ok, _} = nestd_rpc:call("agents", "solo", <<"c">>)
         || _ <- lists:seq(1, 10)],
        ok
    end),
    ?assertEqual(Before + 200, cell_count(Class, "solo")),
    %% Restart: counts persist, bindings re-applied, calls work.
    restart(),
    application:set_env(nestd, rpc_bindings, Bindings,
                        [{persistent, true}]),
    ?assertEqual(50, cell_count(Class, Cell(0))),
    {ok, S5} = nestd_rpc:call("agents", Cell(0), <<"after">>),
    ?assertEqual(51, maps:get(count, S5)),
    ?assertMatch({error, {unknown_binding, _}},
                 nestd_rpc:call("nope", "x", <<"y">>)),
    finish("rpc",
           "calls=1000 cells=20 same_cell_concurrent=200 "
           "errors=unknown+timeout+target restart=1").

flush_rpc_late() ->
    receive {Ref, {ok, _}} when is_reference(Ref) -> flush_rpc_late()
    after 300 -> ok end.

%% ============================ websocket ============================

run_ws() ->
    boot(),
    Sfx = uniq(),
    Class = "sepws" ++ Sfx,
    ws_max_connections(Class),
    %% 150 real connections, distinct cells: handshake, park
    %% (cell shed while socket held), echo wakes, shed again,
    %% second echo on the same socket wakes again.
    Conns = [begin Id = "c" ++ integer_to_list(I),
                   {Sock, Rest} = ws_connect(Class, Id),
                   {Sock, Rest, Id}
             end || I <- lists:seq(1, 150)],
    wait_until(fun() ->
                   Resident = nestd_router:list_resident(),
                   not lists:any(
                         fun({C, _}) -> C =:= Class end, Resident)
               end, 10000, ws_parked_shed),
    Conns2 = [begin Msg = <<"echo-", (integer_to_binary(I))/binary>>,
                    {Payload, Rest2} = ws_echo(Sock, Rest, Msg),
                    ?assertEqual(1, ws_count(Payload)),
                    {Sock, Rest2, Id}
              end || {I, {Sock, Rest, Id}} <-
                         lists:zip(lists:seq(1, 150), Conns)],
    ?assert(length([1 || {C, _} <- nestd_router:list_resident(),
                         C =:= Class]) >= 100),
    [{ok, 1} = nestd_router:shed(Class, Id)
     || {_S, _R, Id} <- Conns2],
    Conns3 = [begin Msg = <<"wake-", (integer_to_binary(I))/binary>>,
                    {Payload, Rest2} = ws_echo(Sock, Rest, Msg),
                    ?assertEqual(2, ws_count(Payload)),
                    {Sock, Rest2, Id}
              end || {I, {Sock, Rest, Id}} <-
                         lists:zip(lists:seq(1, 150), Conns2)],
    [begin ok = gen_tcp:send(Sock, client_frame(8, <<1000:16>>)),
           {{8, <<1000:16>>}, _} = recv_ws_frame(Sock, Rest),
           gen_tcp:close(Sock)
     end || {Sock, Rest, _Id} <- Conns3],
    %% 30 connections to the SAME cell: sequential echoes count
    %% up exactly once each.
    Same = [ws_connect(Class, "shared") || _ <- lists:seq(1, 30)],
    Same2 = lists:foldl(
              fun(I, Acc) ->
                  {Sock, Rest} = lists:nth(I, Same),
                  Msg = <<"shared-", (integer_to_binary(I))/binary>>,
                  {Payload, Rest2} = ws_echo(Sock, Rest, Msg),
                  ?assertEqual(I, ws_count(Payload)),
                  Acc ++ [{Sock, Rest2}]
              end, [], lists:seq(1, 30)),
    ?assertEqual(30, cell_count(Class, "shared")),
    [gen_tcp:close(Sock) || {Sock, _} <- Same2],
    ws_auth_origin(Class),
    ws_handshake_fuzz(Class),
    ws_frame_valid(Class),
    ws_frame_fuzz(Class),
    ws_trickle(Class),
    %% Restart: old sockets are closed by the server going
    %% away (no orphan conns), cell state persists, new
    %% connections echo with the next count.
    {SockR, RestR} = ws_connect(Class, "restartcell"),
    {PayloadR, RestR2} = ws_echo(SockR, RestR, <<"before">>),
    ?assertEqual(1, ws_count(PayloadR)),
    restart(),
    ?assertEqual(closed, recv_closed(SockR, RestR2, 5000)),
    gen_tcp:close(SockR),
    {SockR2, RestR3} = ws_connect(Class, "restartcell"),
    {PayloadR2, _} = ws_echo(SockR2, RestR3, <<"after">>),
    ?assertEqual(2, ws_count(PayloadR2)),
    gen_tcp:close(SockR2),
    finish("ws",
           "conns=150 same_cell=30 auth_origin=ok "
           "handshake_fuzz=14 frame_fuzz=16 restart=1").

ws_max_connections(Class) ->
    application:set_env(nestd, ws_max_connections, 3),
    Conns = [ws_connect(Class, "max" ++ integer_to_list(I))
             || I <- lists:seq(1, 3)],
    ws_expect_reject(ws_req("/ws/" ++ Class ++ "/max4?token=" ++
                            ws_token(), [])),
    [gen_tcp:close(Sock) || {Sock, _} <- Conns],
    application:set_env(nestd, ws_max_connections, 10000),
    wait_until(fun() ->
                   case (catch ws_connect(Class, "maxagain")) of
                       {Sock, _} -> gen_tcp:close(Sock), true;
                       _ -> false
                   end
               end, 10000, ws_max_recover),
    ok.

ws_token() ->
    case os:getenv("NESTD_DATA_TOKEN") of
        false -> binary_to_list(nestd_auth:data_credential());
        T -> T
    end.

ws_key() -> base64:encode(<<"0123456789abcdef">>).

ws_req(Path, ExtraHeaders) ->
    iolist_to_binary(
      ["GET ", Path, " HTTP/1.1\r\n",
       "Host: 127.0.0.1:", integer_to_list(nestd_ws:port()), "\r\n",
       "Upgrade: websocket\r\n",
       "Connection: Upgrade\r\n",
       "Sec-WebSocket-Key: ", ws_key(), "\r\n",
       "Sec-WebSocket-Version: 13\r\n",
       ExtraHeaders,
       "\r\n"]).

%% -> {ok, Sock, Head, Rest} | {error, closed|timeout, Partial}
ws_raw(Req) ->
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, nestd_ws:port(),
                                 [binary, {active, false},
                                  {packet, raw}], 5000),
    ok = gen_tcp:send(Sock, Req),
    case recv_head_client(Sock, <<>>) of
        {ok, Head, Rest} -> {ok, Sock, Head, Rest};
        {error, Reason, Partial} ->
            gen_tcp:close(Sock),
            {error, Reason, Partial}
    end.

recv_head_client(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Rest] -> {ok, Head, Rest};
        [_] ->
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, Data} ->
                    recv_head_client(Sock,
                                     <<Acc/binary, Data/binary>>);
                {error, closed} -> {error, closed, Acc};
                {error, timeout} -> {error, timeout, Acc};
                {error, E} -> {error, E, Acc}
            end
    end.

ws_connect(Class, Id) ->
    Path = "/ws/" ++ Class ++ "/" ++ Id ++ "?token=" ++ ws_token(),
    ws_connect_req(ws_req(Path, [])).

ws_connect_req(Req) ->
    case ws_raw(Req) of
        {ok, Sock, Head, Rest} ->
            ?assert(binary:match(Head, <<"101">>) =/= nomatch),
            Accept = nestd_ws:accept_key(ws_key()),
            ?assert(binary:match(Head, Accept) =/= nomatch),
            {Sock, Rest};
        {error, Reason, Partial} ->
            error({ws_connect_failed, Reason, Partial})
    end.

ws_expect_reject(Req) ->
    bump(),
    case ws_raw(Req) of
        {ok, Sock, Head, _Rest} ->
            gen_tcp:close(Sock),
            case binary:match(Head, <<"101">>) of
                nomatch -> ok;
                _ -> error({ws_expected_reject_got_101, Head})
            end;
        {error, closed, Partial} ->
            case binary:match(Partial, <<"101">>) of
                nomatch -> ok;
                _ -> error({ws_expected_reject_got_101, Partial})
            end;
        {error, Reason, Partial} ->
            error({ws_reject_unexpected, Reason, Partial})
    end.

ws_auth_origin(Class) ->
    Base = "/ws/" ++ Class ++ "/authcell",
    %% No token / wrong token: rejected when data auth is on
    %% (harness tokens); if auth is off these connect, so only
    %% assert rejection when the server requires auth.
    case nestd_auth:data_auth_required() of
        true ->
            ws_expect_reject(ws_req(Base, [])),
            ws_expect_reject(ws_req(Base ++ "?token=wrong-token-123456",
                                    [])),
            ws_expect_reject(
              ws_req(Base, ["Authorization: Bearer wrong-token-123456\r\n"]));
        false -> bump()
    end,
    %% Bearer header and ?token= both work.
    {S1, _} = ws_connect_req(
                ws_req(Base, ["Authorization: Bearer " ++
                              ws_token() ++ "\r\n"])),
    gen_tcp:close(S1),
    {S2, _} = ws_connect(Class, "authcell"),
    gen_tcp:close(S2),
    %% Operator token is also a valid WS credential.
    case os:getenv("NESTD_OPERATOR_TOKEN") of
        false -> bump();
        OpTok ->
            {S3, _} = ws_connect_req(
                        ws_req(Base, ["Authorization: Bearer " ++
                                      OpTok ++ "\r\n"])),
            gen_tcp:close(S3)
    end,
    %% Origin: foreign origin rejected even with a good token;
    %% same-host origin and allowlisted origin accepted.
    ws_expect_reject(
      ws_req(Base ++ "?token=" ++ ws_token(),
             ["Origin: http://evil.example\r\n"])),
    GoodOrigin = "Origin: http://127.0.0.1:" ++
                 integer_to_list(nestd_ws:port()) ++ "\r\n",
    {S4, _} = ws_connect_req(
                ws_req(Base ++ "?token=" ++ ws_token(), [GoodOrigin])),
    gen_tcp:close(S4),
    SavedOrigins = os:getenv("NESTD_WS_ORIGINS"),
    os:putenv("NESTD_WS_ORIGINS", "http://allowed.example"),
    {S5, _} = ws_connect_req(
                ws_req(Base ++ "?token=" ++ ws_token(),
                       ["Origin: http://allowed.example\r\n"])),
    gen_tcp:close(S5),
    case SavedOrigins of
        false -> os:unsetenv("NESTD_WS_ORIGINS");
        V -> os:putenv("NESTD_WS_ORIGINS", V)
    end,
    ok.

ws_handshake_fuzz(Class) ->
    Tok = "?token=" ++ ws_token(),
    Good = "/ws/" ++ Class ++ "/fuzz" ++ Tok,
    Port = integer_to_list(nestd_ws:port()),
    Head = fun(ReqLine, Headers) ->
               iolist_to_binary(
                 [ReqLine, "\r\n",
                  "Host: 127.0.0.1:", Port, "\r\n",
                  Headers, "\r\n"])
           end,
    Std = ["Upgrade: websocket\r\n",
           "Connection: Upgrade\r\n",
           "Sec-WebSocket-Key: ", ws_key(), "\r\n",
           "Sec-WebSocket-Version: 13\r\n"],
    Cases =
        [Head("POST " ++ Good ++ " HTTP/1.1", Std),
         Head("GET " ++ Good ++ " HTTP/1.0", Std),
         Head("GET " ++ Good ++ " HTTP/1.1",
              ["Connection: Upgrade\r\n",
               "Sec-WebSocket-Key: ", ws_key(), "\r\n"]),
         Head("GET " ++ Good ++ " HTTP/1.1",
              ["Upgrade: websocket\r\n",
               "Connection: keep-alive\r\n",
               "Sec-WebSocket-Key: ", ws_key(), "\r\n"]),
         Head("GET " ++ Good ++ " HTTP/1.1",
              ["Upgrade: websocket\r\n",
               "Connection: Upgrade\r\n",
               "Sec-WebSocket-Key: ", ws_key(), "\r\n",
               "Sec-WebSocket-Version: 12\r\n"]),
         Head("GET " ++ Good ++ " HTTP/1.1",
              ["Upgrade: websocket\r\n",
               "Connection: Upgrade\r\n",
               "Sec-WebSocket-Key: ",
               base64:encode(<<"short">>), "\r\n"]),
         Head("GET " ++ Good ++ " HTTP/1.1",
              ["Upgrade: websocket\r\n",
               "Connection: Upgrade\r\n",
               "Sec-WebSocket-Key: !!!not-base64!!!\r\n"]),
         Head("GET " ++ Good ++ " HTTP/1.1",
              Std ++ ["Sec-WebSocket-Key: ", ws_key(), "\r\n"]),
         ws_req("/ws/onlyone" ++ Tok, []),
         ws_req("/ws/" ++ Class ++ "/a/b" ++ Tok, []),
         ws_req("/ws/%2e%2e/x" ++ Tok, []),
         ws_req("/ws/" ++ Class ++ "/%2e%2e" ++ Tok, []),
         Head("GET " ++ Good ++ " HTTP/1.1",
              Std ++ ["BadHeaderWithoutColon\r\n"]),
         iolist_to_binary(
           ["GET ", Good, " HTTP/1.1\r\n",
            "Host: 127.0.0.1:", Port, "\r\n", Std,
            "X-Pad: ", binary:copy(<<"a">>, 70000), "\r\n\r\n"])],
    [ws_expect_reject(Req) || Req <- Cases],
    %% Server still healthy after the fuzz corpus.
    {Sock, Rest} = ws_connect(Class, "afterfuzz"),
    {_Payload, _} = ws_echo(Sock, Rest, <<"alive">>),
    gen_tcp:close(Sock),
    ok.

ws_frame_valid(Class) ->
    {Sock, Rest0} = ws_connect(Class, "frames"),
    %% Ping -> pong with same payload.
    ok = gen_tcp:send(Sock, client_frame(9, <<"pingdata">>)),
    {{10, <<"pingdata">>}, Rest1} = recv_ws_frame(Sock, Rest0),
    %% Pong is ignored; next echo still works.
    ok = gen_tcp:send(Sock, client_frame(10, <<"x">>)),
    {P1, Rest2} = ws_echo(Sock, Rest1, <<"one">>),
    ?assertEqual(1, ws_count(P1)),
    %% Binary frame echoes as binary (opcode 2).
    ok = gen_tcp:send(Sock, client_frame(2, <<0, 1, 2, 255>>)),
    {{2, BinReply}, Rest3} = recv_ws_frame(Sock, Rest2),
    ?assertEqual(2, ws_count(BinReply)),
    %% Empty text frame still wakes/counts.
    {P3, Rest4} = ws_echo(Sock, Rest3, <<>>),
    ?assertEqual(3, ws_count(P3)),
    %% Fragmented text with an interleaved ping.
    ok = gen_tcp:send(Sock, client_frame(0, 1, <<"frag-">>, #{})),
    ok = gen_tcp:send(Sock, client_frame(9, <<"mid">>)),
    {{10, <<"mid">>}, Rest5} = recv_ws_frame(Sock, Rest4),
    ok = gen_tcp:send(Sock, client_frame(0, 0, <<"men">>, #{})),
    ok = gen_tcp:send(Sock, client_frame(1, 0, <<"ted">>, #{})),
    {{1, FragReply}, Rest6} = recv_ws_frame(Sock, Rest5),
    ?assert(binary:match(FragReply, <<"frag-mented">>) =/= nomatch),
    ?assertEqual(4, ws_count(FragReply)),
    %% Frame split byte-by-byte over TCP.
    Frame = client_frame(1, <<"splitme">>),
    [begin ok = gen_tcp:send(Sock, <<Byte>>), timer:sleep(2) end
     || <<Byte>> <= Frame],
    {{1, SplitReply}, Rest7} = recv_ws_frame(Sock, Rest6),
    ?assert(binary:match(SplitReply, <<"splitme">>) =/= nomatch),
    %% Two frames coalesced in one TCP packet: two replies.
    ok = gen_tcp:send(Sock, <<(client_frame(1, <<"first">>))/binary,
                              (client_frame(1, <<"second">>))/binary>>),
    {{1, Co1}, Rest8} = recv_ws_frame(Sock, Rest7),
    {{1, Co2}, Rest9} = recv_ws_frame(Sock, Rest8),
    ?assertEqual(6, ws_count(Co1)),
    ?assertEqual(7, ws_count(Co2)),
    %% 100k text frame (127-length encoding both ways).
    BigMsg = binary:copy(<<"b">>, 100000),
    ok = gen_tcp:send(Sock, client_frame(1, BigMsg)),
    {{1, BigReply}, _Rest10} = recv_ws_frame(Sock, Rest9),
    ?assertEqual(8, ws_count(BigReply)),
    ?assert(byte_size(BigReply) > 100000),
    gen_tcp:close(Sock),
    ok.

ws_frame_fuzz(Class) ->
    Cases =
        [{unmasked, client_frame(1, 1, <<"hi">>, #{masked => false}),
          1002},
         {rsv1, client_frame(1, 1, <<"hi">>, #{rsv => 4}), 1002},
         {bad_opcode3, client_frame(1, 3, <<"hi">>, #{}), 1002},
         {bad_opcode11, client_frame(1, 11, <<"hi">>, #{}), 1002},
         {fragmented_ping, client_frame(0, 9, <<"x">>, #{}), 1002},
         {big_ping, client_frame(1, 9, binary:copy(<<"p">>, 126),
                                 #{}), 1002},
         {nonminimal126,
          client_frame(1, 1, <<"hi">>, #{len_enc => force126}), 1002},
         {nonminimal127,
          client_frame(1, 1, binary:copy(<<"x">>, 100),
                       #{len_enc => force127}), 1002},
         {close_1byte, client_frame(1, 8, <<3>>, #{}), 1002},
         {close_1005, client_frame(1, 8, <<1005:16>>, #{}), 1002},
         {close_999, client_frame(1, 8, <<999:16>>, #{}), 1002},
         {continuation_no_frag, client_frame(1, 0, <<"x">>, #{}),
          1002},
         {oversized_header,
          client_frame(1, 1, <<>>, #{len_enc => {raw, 2097152}}),
          1009}],
    [begin {Sock, Rest} = ws_connect(Class,
                                      "fz" ++ atom_to_list(Name)),
           ok = gen_tcp:send(Sock, Bytes),
           expect_ws_close(Sock, Rest, Code),
           gen_tcp:close(Sock)
     end || {Name, Bytes, Code} <- Cases],
    %% New data frame while a fragmented message is open.
    {S1, R1} = ws_connect(Class, "fzfragopen"),
    ok = gen_tcp:send(S1, client_frame(0, 1, <<"part">>, #{})),
    ok = gen_tcp:send(S1, client_frame(1, 1, <<"new">>, #{})),
    expect_ws_close(S1, R1, 1002),
    gen_tcp:close(S1),
    %% Fragmented message over the 1 MiB cap.
    {S2, R2} = ws_connect(Class, "fzbigfrag"),
    Chunk = binary:copy(<<"c">>, 600000),
    ok = gen_tcp:send(S2, client_frame(0, 1, Chunk, #{})),
    ok = gen_tcp:send(S2, client_frame(1, 0, Chunk, #{})),
    expect_ws_close(S2, R2, 1009),
    gen_tcp:close(S2),
    %% Random garbage frames: server closes (protocol error or
    %% partial-frame deadline), never hangs or crashes.
    application:set_env(nestd, ws_frame_deadline_ms, 300),
    rand:seed(exsplus, {7, 8, 9}),
    [begin {Sock, Rest} = ws_connect(Class,
                                     "fzrand" ++ integer_to_list(I)),
           Garbage = <<16#83, (crypto:strong_rand_bytes(
                                 rand:uniform(64)))/binary>>,
           ok = gen_tcp:send(Sock, Garbage),
           ?assertEqual(closed, recv_closed(Sock, Rest, 5000)),
           gen_tcp:close(Sock)
     end || I <- lists:seq(1, 30)],
    application:set_env(nestd, ws_frame_deadline_ms, 30000),
    {Sock, Rest} = ws_connect(Class, "afterframefuzz"),
    {_P, _} = ws_echo(Sock, Rest, <<"alive">>),
    gen_tcp:close(Sock),
    ok.

ws_trickle(Class) ->
    %% Partial frame trickle hits the frame deadline.
    application:set_env(nestd, ws_frame_deadline_ms, 300),
    {Sock, Rest} = ws_connect(Class, "trickle"),
    ok = gen_tcp:send(Sock, <<16#81>>),
    ?assertEqual(closed, recv_closed(Sock, Rest, 5000)),
    gen_tcp:close(Sock),
    application:set_env(nestd, ws_frame_deadline_ms, 30000),
    %% Partial handshake trickle hits the handshake deadline.
    application:set_env(nestd, ws_handshake_deadline_ms, 300),
    {ok, S2} = gen_tcp:connect({127, 0, 0, 1}, nestd_ws:port(),
                               [binary, {active, false}], 5000),
    ok = gen_tcp:send(S2, <<"GET /ws/", (list_to_binary(Class))/binary,
                            "/slow HTTP/1.1\r\nHost: x\r\n">>),
    ?assertEqual(closed, recv_closed(S2, <<>>, 5000)),
    gen_tcp:close(S2),
    application:set_env(nestd, ws_handshake_deadline_ms, 10000),
    ok.

%% Client frame builder: masked by default (RFC6455), with
%% knobs for the fuzz cases.
client_frame(Op, Payload) -> client_frame(1, Op, Payload, #{}).

client_frame(Fin, Op, Payload, Opts) ->
    Masked = maps:get(masked, Opts, true),
    Rsv = maps:get(rsv, Opts, 0),
    B0 = (Fin bsl 7) bor (Rsv bsl 4) bor Op,
    Len = byte_size(Payload),
    LenBytes = case maps:get(len_enc, Opts, auto) of
                   auto when Len < 126 -> <<Len>>;
                   auto when Len < 65536 -> <<126, Len:16>>;
                   auto -> <<127, Len:64>>;
                   force126 -> <<126, Len:16>>;
                   force127 -> <<127, Len:64>>;
                   {raw, N} when N < 65536 -> <<126, N:16>>;
                   {raw, N} -> <<127, N:64>>
               end,
    case Masked of
        false ->
            <<B0, LenBytes/binary, Payload/binary>>;
        true ->
            Mask = <<1, 2, 3, 4>>,
            <<First, RestLen/binary>> = LenBytes,
            MaskedPayload = mask_payload(Payload, Mask),
            <<B0, (First bor 16#80), RestLen/binary, Mask/binary,
              MaskedPayload/binary>>
    end.

mask_payload(Payload, Mask) ->
    << <<(B bxor binary:at(Mask, I rem 4))>>
       || {I, B} <- lists:enumerate(0, binary_to_list(Payload)) >>.

ws_echo(Sock, Rest, Msg) ->
    ok = gen_tcp:send(Sock, client_frame(1, Msg)),
    {{1, Payload}, Rest2} = recv_ws_frame(Sock, Rest),
    case Msg of
        <<>> -> ok;
        _ -> ?assert(binary:match(Payload, Msg) =/= nomatch)
    end,
    {Payload, Rest2}.

ws_count(Payload) ->
    maps:get(<<"count">>, nestd_json:decode(Payload)).

recv_ws_frame(Sock, Buf) ->
    case nestd_ws:decode_frame(Buf) of
        {ok, Op, Payload, Rest} -> {{Op, Payload}, Rest};
        incomplete ->
            case gen_tcp:recv(Sock, 0, 15000) of
                {ok, Data} ->
                    recv_ws_frame(Sock, <<Buf/binary, Data/binary>>);
                {error, E} -> error({ws_recv, E, Buf})
            end;
        {error, E} -> error({ws_decode, E})
    end.

expect_ws_close(Sock, Rest, Code) ->
    bump(),
    {{8, Payload}, _} = recv_ws_frame(Sock, Rest),
    case Payload of
        <<Code:16, _/binary>> -> ok;
        _ -> error({ws_close_code, Code, Payload})
    end.

%% Drain until the server closes; returns closed, or raises on
%% timeout. Buffered bytes are consumed first.
recv_closed(Sock, Buf, Timeout) ->
    case Buf of
        <<>> ->
            case gen_tcp:recv(Sock, 0, Timeout) of
                {error, closed} -> closed;
                {ok, Data} -> recv_closed(Sock, Data, Timeout);
                {error, E} -> error({recv_closed, E})
            end;
        _ -> recv_closed(Sock, <<>>, Timeout)
    end.
