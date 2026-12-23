%% v1.2.1 slice B: chaos / fuzz regressions.
%% kill-9 during writes (subprocess), disk-full + corrupt
%% recovery (typed errors, no resurrection), concurrent
%% CAS/queue/SQL stress, HTTP/WS fuzz corpus (malformed input
%% must not crash or hang the daemon), config/env matrix.
%% Run standalone via scripts/chaos-check.sh or nestd_v12_tests:run().
-module(nestd_v12_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertMatch(Pat, Expr), (fun() -> case (Expr) of Pat -> ok; Other -> error({assertMatch, ?LINE, Other}) end end)()).
-define(assertNot(X), (fun() -> case (X) of false -> ok; Other -> error({assertNot, ?LINE, Other}) end end)()).


run() ->
    Dir = "/tmp/nestd-v12-test-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    put(v12_dir, Dir),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    application:set_env(nestd, http_port, 0, [{persistent,true}]),
    application:set_env(nestd, ws_port, 0, [{persistent,true}]),
    application:set_env(nestd, data_auth, true, [{persistent,true}]),
    application:set_env(nestd, node_id, "v12-node", [{persistent,true}]),
    [os:unsetenv(V) || V <- ["NESTD_CONFIG", "NESTD_BIND",
                             "NESTD_OPERATOR_AUTH", "NESTD_DATA_AUTH",
                             "NESTD_HTTP_PORT", "NESTD_WS_PORT",
                             "NESTD_TLS_PORT", "NESTD_TLS_CERT_FILE",
                             "NESTD_TLS_KEY_FILE", "NESTD_STORE_BACKEND",
                             "NESTD_STORE_DIR"]],
    [os:unsetenv("NESTD_FEATURE_" ++
                 string:uppercase(atom_to_list(F)))
     || F <- nestd_features:known()],
    os:putenv("NESTD_OPERATOR_SECRET", "v12-operator-secret-0123456789"),
    os:putenv("NESTD_DATA_TOKEN", "v12-data-token-0123456789abcdef"),
    os:putenv("NESTD_OPERATOR_TOKEN", "v12-operator-token-0123456789ab"),
    os:putenv("NESTD_ADMIN_TOKEN", "v12-admin-token-0123456789abcdef"),
    os:putenv("NESTD_ALLOW_FAKE", "1"),
    _ = application:stop(nestd), timer:sleep(200),
    {ok, _} = application:ensure_all_started(nestd),
    Tests = [json_fuzz_corpus, env_expand_cycle,
             config_strict_matrix, app_config_env_matrix,
             store_typed_errors, store_stale_lock,
             concurrent_cas, kv_corrupt_no_resurrection,
             sql_chaos, sql_concurrent_stress,
             queue_concurrent_stress, http_fuzz_corpus,
             http_route_errors_typed, security_regressions,
             activation_supervision, incremental_persist,
             ws_fuzz_corpus,
             kill9_during_writes, disk_full_typed],
    [begin io:format("v12 ~p~n", [T]), ok = ?MODULE:T() end || T <- Tests],
    io:format("v12: ~p tests pass~n", [length(Tests)]), ok.

dir() -> get(v12_dir).
auth_hdr() -> "Authorization: " ++ "Bearer " ++
              os:getenv("NESTD_DATA_TOKEN") ++ "\r\n".
oper_hdr() -> "Authorization: " ++ "Bearer " ++
              os:getenv("NESTD_OPERATOR_TOKEN") ++ "\r\n".

%% Run Fun in N parallel workers, collect all results.
parallel(N, Fun) ->
    Self = self(),
    Pids = [spawn(fun() -> Self ! {done, self(), (catch Fun(I))} end)
            || I <- lists:seq(1, N)],
    [receive {done, Pid, R} -> R
     after 60000 -> error({parallel_timeout, Pid})
     end || Pid <- Pids].

%% ---------------- JSON / env fuzz ----------------

json_fuzz_corpus() ->
    %% Valid round-trips.
    [?assertEqual(V, nestd_json:decode(nestd_json:encode(V)))
     || V <- [#{<<"a">> => [1, 2.5, true, null, <<"x">>]},
              [1, -2, 0, 1.0e10], <<"héllo"/utf8>>, #{}, []]],
    ?assertEqual(#{<<"a">> => 1}, nestd_json:decode(<<" { \"a\" : 1 } ">>)),
    ?assertEqual(1.5, nestd_json:decode(<<"1.5">>)),
    ?assertEqual(100.0, nestd_json:decode(<<"1e2">>)),
    ?assertEqual(-0.25, nestd_json:decode(<<"-2.5e-1">>)),
    %% Malformed corpus: deliberate invalid_json, never badarg /
    %% case_clause / function_clause, never a silent accept.
    Bad = [<<"01">>, <<"+1">>, <<"1.">>, <<".5">>, <<"1e">>, <<"1e+">>,
           <<"1e999">>, <<"-">>, <<"--1">>, <<"0x10">>, <<"NaN">>,
           <<"Infinity">>, <<"[1,]">>, <<"{\"a\":1,}">>, <<"[1 2]">>,
           <<"{\"a\" 1}">>, <<"{\"a\":}">>, <<"{a:1}">>, <<"'x'">>,
           <<"\"\\ud800\"">>, <<"\"\\udc00\"">>,
           <<"\"\\ud800\\u0041\"">>, <<"\"\\u00zz\"">>, <<"\"\\x\"">>,
           <<34, 255, 34>>, <<34, 1, 34>>, <<"tru">>, <<"truex">>,
           <<"nul">>, <<"1 2">>, <<>>, <<"   ">>, <<"[">>, <<"{">>,
           <<"\"unterminated">>, binary:copy(<<"[">>, 5000),
           binary:copy(<<"9">>, 5000)],
    [case (catch nestd_json:decode(B)) of
         {'EXIT', {{invalid_json, _}, _}} -> ok;
         {'EXIT', {control_char_in_json_string, _}} -> ok;
         Other -> error({json_bad_accepted, B, Other})
     end || B <- Bad],
    ?assertMatch({'EXIT', {{duplicate_json_key, _}, _}},
                 (catch nestd_json:decode(<<"{\"a\":1,\"a\":2}">>))),
    %% Encode: no silent drops, output always valid JSON.
    ?assertEqual(<<"{\"1\":\"a\"}">>,
                 nestd_json:encode(#{1 => <<"a">>})),
    Enc = nestd_json:encode(<<255, 254, "ok">>),
    ?assertMatch(<<34, _/binary>>, Enc),
    _ = nestd_json:decode(Enc),
    ?assertMatch({'EXIT', {{invalid_json_value, _}, _}},
                 (catch nestd_json:encode({1, 2}))),
    ?assertMatch({'EXIT', {{invalid_json_key, _}, _}},
                 (catch nestd_json:encode(#{{1,2} => 3}))),
    %% Random bytes: value or invalid_json, never other crash/hang.
    rand:seed(exsplus, {12, 34, 56}),
    T0 = erlang:monotonic_time(millisecond),
    [case (catch nestd_json:decode(
                   crypto:strong_rand_bytes(rand:uniform(128)))) of
         {'EXIT', {{invalid_json, _}, _}} -> ok;
         {'EXIT', {control_char_in_json_string, _}} -> ok;
         {'EXIT', {{duplicate_json_key, _}, _}} -> ok;
         V when is_map(V); is_list(V); is_binary(V);
                is_number(V); is_boolean(V); V =:= null -> ok;
         Other -> error({json_fuzz, Other})
     end || _ <- lists:seq(1, 2000)],
    ?assert(erlang:monotonic_time(millisecond) - T0 < 10000),
    ok.

env_expand_cycle() ->
    os:putenv("V12_SELF", "${V12_SELF}"),
    os:putenv("V12_A", "${V12_B}"),
    os:putenv("V12_B", "${V12_A}"),
    os:putenv("V12_C", "hello"),
    os:putenv("V12_D", "${V12_C}-world"),
    %% These hung forever before the fix.
    ?assertEqual("", nestd_env:expand("${V12_SELF}")),
    ?assertEqual("", nestd_env:expand("${V12_A}")),
    ?assertEqual("hello-world", nestd_env:expand("${V12_D}")),
    ?assertEqual("hello/hello",
                 nestd_env:expand("${V12_C}/${V12_C}")),
    ?assertEqual("x", nestd_env:expand("x${V12_UNSET_XYZ}")),
    Many = lists:flatten(lists:duplicate(50, "${V12_C}")),
    ?assertEqual(250, length(nestd_env:expand(Many))),
    ?assertEqual("se***et", nestd_env:redact(<<"secret">>)),
    ?assertEqual("***", nestd_env:redact(<<"abc">>)),
    [os:unsetenv(V) || V <- ["V12_SELF","V12_A","V12_B","V12_C","V12_D"]],
    ok.

%% ---------------- config / env matrix ----------------

write_tmp(Name, Content) ->
    Path = dir() ++ "-" ++ Name,
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Path, Content),
    Path.

config_strict_matrix() ->
    ?assertMatch({error, {config_read, _, enoent}},
                 nestd_config:load_strict("/tmp/nestd-v12-missing.yml")),
    Cases = [{"malformed.yml", <<"http_port 9999\n">>, malformed_config},
             {"dup.yml", <<"http_port: 1\nhttp_port: 2\n">>,
              duplicate_config_keys},
             {"unknown.yml", <<"nope: 1\n">>, unknown_keys},
             {"emptykey.yml", <<": value\n">>, malformed_config},
             {"spacekey.yml", <<"http port: 1\n">>, malformed_config},
             {"badutf8.yml", <<255, 254, ": 1\n">>, config_encoding}],
    [begin Path = write_tmp(Name, Content),
           ?assertMatch({error, {Tag, _}},
                        nestd_config:load_strict(Path))
     end || {Name, Content, Tag} <- Cases],
    %% BOM + CRLF + comments + features section are fine.
    Good = write_tmp("good.yml",
                     <<16#EF,16#BB,16#BF,
                       "# comment\r\nhttp_port: 18961\r\n"
                       "features:\r\n  pg: off\r\n">>),
    {ok, Cfg} = nestd_config:load_strict(Good),
    ?assertEqual("18961", maps:get("http_port", Cfg)),
    ?assertEqual("off", maps:get("features.pg", Cfg)),
    %% Lenient load/1: map, last duplicate wins, typed IO error.
    Dup = write_tmp("dup2.yml", <<"a: 1\na: 2\n">>),
    ?assertEqual("2", maps:get("a", nestd_config:load(Dup))),
    ?assertMatch({'EXIT', {{error, {config_read, _, enoent}}, _}},
                 (catch nestd_config:load("/tmp/nestd-v12-missing.yml"))),
    ok.

app_env_keys() ->
    [http_port, ws_port, tls_port, tls_cert_file, tls_key_file,
     store_dir, assets_dir, node_id, idle_ms, lease_ttl_ms,
     max_body_bytes, peer_port, cell_history_cap, max_connections,
     http_rate_per_sec, http_max_inflight, sqlite_pool_size,
     control_rotation_grace_ms, docker_socket, podman_socket,
     container_image, kv_origin, operator_secret, data_token,
     operator_token, admin_token, secret_store_key, peer_secret,
     control_secret, queue_sync, data_auth, control_enabled,
     container_backend, cell_state_backend, rpc_bindings, features].
os_env_keys() ->
    ["NESTD_CONFIG","NESTD_BIND","NESTD_OPERATOR_AUTH",
     "NESTD_DATA_AUTH","NESTD_HTTP_PORT","NESTD_WS_PORT",
     "NESTD_TLS_PORT","NESTD_TLS_CERT_FILE","NESTD_TLS_KEY_FILE",
     "NESTD_STORE_DIR","NESTD_OPERATOR_SECRET","NESTD_DATA_TOKEN",
     "NESTD_OPERATOR_TOKEN","NESTD_ADMIN_TOKEN","NESTD_SECRET_KEY",
     "NESTD_STORE_BACKEND","NESTD_FEATURE_PG"].

app_config_env_matrix() ->
    SavedApp = [{K, application:get_env(nestd, K)} || K <- app_env_keys()],
    SavedOs = [{K, os:getenv(K)} || K <- os_env_keys()],
    try
        %% {ConfigContent | none, [{Env, Value}], ok | error}
        Cases =
            [{<<"http_port: 99999\n">>, [], error},
             {<<"http_port: -1\n">>, [], error},
             {<<"http_port: 0\n">>, [], error},
             {<<"http_port: abc\n">>, [], error},
             {<<"http_port: 18961\nws_port: 18961\n">>, [], error},
             {<<"tls_port: -1\n">>, [], error},
             {<<"idle_ms: -5\n">>, [], error},
             {<<"lease_ttl_ms: 0\n">>, [], error},
             {<<"max_body_bytes: 0\n">>, [], error},
             {<<"max_connections: 0\n">>, [], error},
             {<<"sqlite_pool_size: 99999\n">>, [], error},
             {<<"store_dir: \n">>, [], error},
             {<<"node_id: \n">>, [], error},
             {<<"data_token: \n">>, [], error},
             {<<"features:\n  pg: banana\n">>, [], error},
             {<<"features: banana\n">>, [], error},
             {<<"data_auth: banana\n">>, [], error},
             {<<"data_auth: yes\n">>, [], ok},
             {<<"container_backend: bogus\n">>, [], error},
             {<<"cell_state_backend: bogus\n">>, [], error},
             {<<"rpc_bindings: nocolon\n">>, [], error},
             {<<"store_backend: tape\n">>, [], error},
             {<<"store_backend: bucket\n">>, [], error},
             {<<"cell_history_cap: 42\n">>, [], ok},
             {none, [{"NESTD_HTTP_PORT", "99999"}], error},
             {none, [{"NESTD_HTTP_PORT", "abc"}], error},
             {none, [{"NESTD_HTTP_PORT", ""}], error},
             {none, [{"NESTD_HTTP_PORT", "18961"},
                     {"NESTD_WS_PORT", "18961"}], error},
             {none, [{"NESTD_HTTP_PORT", "0"},
                     {"NESTD_WS_PORT", "0"}], ok},
             {none, [{"NESTD_BIND", "not-an-ip"}], error},
             {none, [{"NESTD_BIND", "127.0.0.1"}], ok},
             {none, [{"NESTD_FEATURE_PG", "banana"}], error},
             {none, [{"NESTD_FEATURE_PG", "off"}], ok},
             {none, [{"NESTD_OPERATOR_AUTH", "banana"}], error},
             {none, [{"NESTD_OPERATOR_AUTH", "OFF"}], error},
             {none, [{"NESTD_DATA_AUTH", "off"}], ok},
             {none, [{"NESTD_DATA_TOKEN", ""}], error},
             {none, [{"NESTD_STORE_DIR", ""}], error}],
        [begin
             restore_os(SavedOs),
             restore_app(SavedApp),
             case Content of
                 none -> os:unsetenv("NESTD_CONFIG");
                 _ -> os:putenv("NESTD_CONFIG",
                                write_tmp("matrix.yml", Content))
             end,
             [os:putenv(K, V) || {K, V} <- Env],
             Result = nestd_app:apply_env_config(),
             case Expect of
                 ok -> ?assertEqual(ok, Result);
                 error -> ?assertMatch({error, _}, Result)
             end
         end || {Content, Env, Expect} <- Cases],
        %% Missing config file is a typed boot error.
        restore_os(SavedOs), restore_app(SavedApp),
        os:putenv("NESTD_CONFIG", "/tmp/nestd-v12-missing.yml"),
        ?assertMatch({error, {config_read, _, enoent}},
                     nestd_app:apply_env_config()),
        ok
    after
        restore_os(SavedOs),
        restore_app(SavedApp)
    end.

restore_os(Saved) ->
    [case V of false -> os:unsetenv(K); _ -> os:putenv(K, V) end
     || {K, V} <- Saved], ok.
restore_app(Saved) ->
    [case V of
         undefined -> application:unset_env(nestd, K);
         {ok, Val} -> application:set_env(nestd, K, Val, [{persistent,true}])
     end || {K, V} <- Saved], ok.

%% ---------------- store / KV ----------------

store_typed_errors() ->
    D = dir(),
    ok = filelib:ensure_dir(D ++ "/adir/x"),
    ?assertMatch({error, {store_write, "adir", eisdir}},
                 nestd_store:put("adir", v)),
    ?assertMatch({error, {store_write, "adir", eisdir}},
                 nestd_store:put_cas("adir", v, none)),
    ?assertMatch({error, {store_write, "adir", _}},
                 nestd_store:put_binary("adir", <<"x">>)),
    {ok, _} = nestd_store:put("afile", v),
    ?assertMatch({error, {store_write, "afile/sub", _}},
                 nestd_store:put("afile/sub", v)),
    ?assertMatch({error, {store_delete, "adir", _}},
                 nestd_store:delete("adir")),
    %% Invalid / aliasing keys rejected, target untouched.
    {ok, _} = nestd_store:put("a/b", original),
    [?assertMatch({error, {invalid_key, _}}, nestd_store:put(K, v))
     || K <- ["", ".", "..", "a/../b", "a/./b", "/a//b", "a/b/"]],
    ?assertMatch({ok, _, original}, nestd_store:get("a/b")),
    ?assertMatch({error, {invalid_key, _}}, nestd_store:get("../etc")),
    ?assertEqual([], nestd_store:list("../")),
    %% Corrupt: typed, CAS is not conflict, file not overwritten.
    {ok, _} = nestd_store:put("corrupt1", v1),
    ok = file:write_file(D ++ "/corrupt1", <<"garbage">>),
    ?assertEqual({error, {corrupt, "corrupt1"}},
                 nestd_store:get("corrupt1")),
    ?assertEqual({error, {corrupt, "corrupt1"}},
                 nestd_store:put_cas("corrupt1", v2, 1)),
    ?assertEqual({ok, <<"garbage">>},
                 file:read_file(D ++ "/corrupt1")),
    %% Valid term, wrong shape / non-integer version = corrupt.
    ok = file:write_file(D ++ "/corrupt2",
                         term_to_binary({notaversion, v})),
    ?assertEqual({error, {corrupt, "corrupt2"}},
                 nestd_store:get("corrupt2")),
    %% Tmp orphans + locks never listed as keys.
    ok = file:write_file(D ++ "/ghost.tmp.123.456", <<"x">>),
    Keys = nestd_store:list(""),
    ?assertNot(lists:member("ghost.tmp.123.456", Keys)),
    ?assertNot(lists:any(fun(K) -> lists:prefix(".locks/", K) end, Keys)),
    ?assert(lists:member("a/b", Keys)),
    ok.

store_stale_lock() ->
    D = dir(),
    {ok, _} = nestd_store:put("lockkey", v1),
    {ok, V1, v1} = nestd_store:get("lockkey"),
    Hash = integer_to_list(erlang:phash2("lockkey", 16#ffffffff), 16),
    Lock = D ++ "/.locks/" ++ Hash ++ ".lock",
    ok = filelib:ensure_dir(Lock ++ ".x"),
    %% Dead owner (kill -9 during CAS): stolen immediately.
    %% Lock is a file whose owner content is complete before
    %% the lock becomes visible (tmp + hard link).
    ok = file:write_file(Lock, "999999 <0.99999.0> tok1\n"),
    T0 = erlang:monotonic_time(millisecond),
    ?assertEqual({ok, V1 + 1},
                 nestd_store:put_cas("lockkey", v2, V1)),
    ?assert(erlang:monotonic_time(millisecond) - T0 < 3000),
    %% Empty/corrupt owner, however old: NEVER stolen by age.
    %% Age stealing broke mutual exclusion when a holder was
    %% descheduled (or the wall clock jumped) between lock
    %% creation and owner write: two CAS holders ran at once
    %% and a concurrent secrets put was lost. The contender
    %% must wait; removing the lock unblocks it.
    {ok, V2, v2} = nestd_store:get("lockkey"),
    ok = file:write_file(Lock, <<>>),
    Past = calendar:gregorian_seconds_to_datetime(
             calendar:datetime_to_gregorian_seconds(
               calendar:universal_time()) - 3600),
    ok = file:change_time(Lock, Past),
    Self = self(),
    _Pid = spawn(fun() ->
                     Self ! {cas_done,
                             nestd_store:put_cas("lockkey", v3, V2)}
                 end),
    receive {cas_done, Early} -> error({stolen_empty_lock, Early})
    after 400 -> ok end,
    ok = file:delete(Lock),
    receive {cas_done, Done} -> ?assertEqual({ok, V2 + 1}, Done)
    after 5000 -> error(cas_stuck_after_lock_removed) end,
    ok.

concurrent_cas() ->
    %% put_cas(none): exactly one winner of 50.
    Results = parallel(50, fun(I) ->
                               nestd_store:put_cas("race/key", I, none)
                           end),
    ?assertEqual(1, length([1 || {ok, 1} <- Results])),
    ?assertEqual(49, length([1 || {error, conflict} <- Results])),
    %% CAS increment: no lost updates under contention.
    {ok, 1} = nestd_store:put_cas("counter", 0, none),
    Inc = fun(_) ->
              (fun Loop() ->
                   {ok, Ver, Val} = nestd_store:get("counter"),
                   case nestd_store:put_cas("counter", Val + 1, Ver) of
                       {ok, _} -> ok;
                       {error, conflict} -> Loop()
                   end
               end)()
          end,
    ?assertEqual(lists:duplicate(50, ok), parallel(50, Inc)),
    ?assertMatch({ok, _, 50}, nestd_store:get("counter")),
    ok.

kv_corrupt_no_resurrection() ->
    D = dir(),
    ok = nestd_kv:put("ns12", "k", <<"v1">>),
    ?assertEqual({ok, <<"v1">>}, nestd_kv:get("ns12", "k")),
    ok = file:write_file(D ++ "/kv/ns12/k", <<"garbage">>),
    %% Corrupt is an error, never not_found; writes do not
    %% resurrect/overwrite it silently.
    ?assertMatch({error, {corrupt, _}}, nestd_kv:get("ns12", "k")),
    ?assertMatch({error, {corrupt, _}},
                 nestd_kv:put("ns12", "k", <<"v2">>)),
    ?assertMatch({error, {corrupt, _}}, nestd_kv:delete("ns12", "k")),
    ?assertEqual({ok, <<"garbage">>},
                 file:read_file(D ++ "/kv/ns12/k")),
    %% Wrong-shape entry.
    {ok, _} = nestd_store:put("kv/ns12/weird", weird_shape),
    ?assertMatch({error, {corrupt, _}}, nestd_kv:get("ns12", "weird")),
    ?assertMatch({error, {corrupt, _}},
                 nestd_kv:put("ns12", "weird", <<"x">>)),
    %% Tombstone: stale replica put cannot resurrect.
    ok = nestd_kv:put("ns12", "gone", <<"v">>),
    {ok, _, Ts} = nestd_kv:get_versioned("ns12", "gone"),
    ok = nestd_kv:delete("ns12", "gone"),
    ?assertEqual(not_found, nestd_kv:get("ns12", "gone")),
    ?assertMatch({stale, _},
                 nestd_kv:apply_entry("ns12", "gone",
                                      {value, <<"zombie">>}, Ts)),
    ?assertEqual(not_found, nestd_kv:get("ns12", "gone")),
    %% Invalid inputs typed.
    ?assertMatch({error, {invalid_ttl, _}},
                 nestd_kv:put("ns12", "x", <<"v">>, -1)),
    ?assertMatch({error, {invalid_limit, _}},
                 nestd_kv:list_page("ns12", none, 0)),
    ?assertMatch({error, _}, nestd_kv:put("ns12", "../evil", <<"v">>)),
    %% list_page skips corrupt, still lists live keys.
    ok = nestd_kv:put("ns12", "live", <<"v">>),
    {ok, Page, _} = nestd_kv:list_page("ns12", none, 100),
    ?assert(lists:member("live", Page)),
    ?assertNot(lists:member("k", Page)),
    ok.

%% ---------------- SQL ----------------

sql_chaos() ->
    D = dir(),
    ok = nestd_sql:create_table("chaos", "t"),
    {ok, 1} = nestd_sql:insert("chaos", "t", #{<<"id">> => 1}),
    %% Invalid inputs typed, nothing inserted.
    ?assertEqual({error, invalid_row},
                 nestd_sql:insert("chaos", "t", notamap)),
    ?assertEqual({error, invalid_row},
                 nestd_sql:insert_batch("chaos", "t",
                                        [#{<<"id">> => 2}, 42])),
    ?assertEqual({error, invalid_rows},
                 nestd_sql:insert_batch("chaos", "t", notalist)),
    ?assertEqual({error, invalid_where},
                 nestd_sql:select("chaos", "t", notamap)),
    ?assertMatch({error, {invalid_db, _}},
                 nestd_sql:insert("../evil", "t", #{})),
    ?assertMatch({error, {invalid_db, _}},
                 nestd_sql:select("a/b", "t")),
    {ok, Rows1} = nestd_sql:select("chaos", "t"),
    ?assertEqual(1, length(Rows1)),
    %% Torn log tail: prefix survives, tail truncated, new
    %% inserts work and are not duplicated on reload.
    {ok, 2} = nestd_sql:insert("chaos", "t", #{<<"id">> => 2}),
    Log = D ++ "/sql/chaos/log.bin",
    {ok, Fd} = file:open(Log, [append, raw]),
    ok = file:write(Fd, <<100:32, 1:32, "partial">>),
    ok = file:close(Fd),
    {ok, Rows2} = nestd_sql:select("chaos", "t"),
    ?assertEqual([1, 2], [maps:get(<<"id">>, R) || R <- Rows2]),
    {ok, 3} = nestd_sql:insert("chaos", "t", #{<<"id">> => 3}),
    {ok, Rows3} = nestd_sql:select("chaos", "t"),
    ?assertEqual([1, 2, 3], [maps:get(<<"id">>, R) || R <- Rows3]),
    %% Corrupt base (same size, mtime bumped): cache must not
    %% serve stale rows; typed error; file left untouched.
    Base = D ++ "/sql/chaos/base",
    {ok, Orig} = file:read_file(Base),
    Corrupt = binary:copy(<<"z">>, byte_size(Orig)),
    ok = file:write_file(Base, Corrupt),
    Future = calendar:gregorian_seconds_to_datetime(
               calendar:datetime_to_gregorian_seconds(
                 calendar:universal_time()) + 5),
    ok = file:change_time(Base, Future),
    ?assertMatch({error, {corrupt, _}}, nestd_sql:select("chaos", "t")),
    ?assertMatch({error, {corrupt, _}},
                 nestd_sql:insert("chaos", "t", #{<<"id">> => 9})),
    ?assertEqual({ok, Corrupt}, file:read_file(Base)),
    %% Restore: rows back exactly, no resurrection of id 9.
    ok = file:write_file(Base, Orig),
    Future2 = calendar:gregorian_seconds_to_datetime(
                calendar:datetime_to_gregorian_seconds(
                  calendar:universal_time()) + 10),
    ok = file:change_time(Base, Future2),
    {ok, Rows4} = nestd_sql:select("chaos", "t"),
    ?assertEqual([1, 2, 3], [maps:get(<<"id">>, R) || R <- Rows4]),
    ok.

sql_concurrent_stress() ->
    ok = nestd_sql:create_table("stress", "t"),
    Results = parallel(20, fun(I) ->
        [{ok, _} = nestd_sql:insert("stress", "t",
                                    #{<<"seq">> => I * 100 + J})
         || J <- lists:seq(1, 25)],
        ok
    end),
    ?assertEqual(lists:duplicate(20, ok), Results),
    {ok, Rows} = nestd_sql:select("stress", "t"),
    ?assertEqual(500, length(Rows)),
    Seqs = lists:sort([maps:get(<<"seq">>, R) || R <- Rows]),
    Expected = lists:sort([I * 100 + J || I <- lists:seq(1, 20),
                                          J <- lists:seq(1, 25)]),
    ?assertEqual(Expected, Seqs),
    ok.

%% ---------------- queue ----------------

queue_concurrent_stress() ->
    Q = "v12stress",
    Producers = parallel(20, fun(I) ->
        [{ok, _} = nestd_queue:push(Q, I * 100 + J)
         || J <- lists:seq(1, 25)],
        ok
    end),
    ?assertEqual(lists:duplicate(20, ok), Producers),
    ?assertEqual(500, maps:get(ready, nestd_queue:depth(Q))),
    catch ets:delete(v12_qcount),
    ets:new(v12_qcount, [named_table, public]),
    ets:insert(v12_qcount, {acked, 0}),
    ets:insert(v12_qcount, {ids, []}),
    Consumer = fun(_) ->
        (fun Loop() ->
             case ets:lookup_element(v12_qcount, acked, 2) >= 500 of
                 true -> ok;
                 false ->
                     case nestd_queue:pull(Q) of
                         empty -> timer:sleep(5), Loop();
                         {ok, Id, _Body, Token} ->
                             ok = nestd_queue:ack(Q, Id, Token),
                             ets:update_counter(v12_qcount, acked, 1),
                             Loop()
                     end
             end
         end)()
    end,
    ?assertEqual(lists:duplicate(10, ok), parallel(10, Consumer)),
    Depth = nestd_queue:depth(Q),
    ?assertEqual(0, maps:get(ready, Depth)),
    ?assertEqual(0, maps:get(inflight, Depth)),
    ?assertEqual([], nestd_queue:dlq(Q)),
    ets:delete(v12_qcount),
    %% Batch + nack token rotation spot check.
    {ok, [_Id1, _Id2]} = nestd_queue:push_batch("v12batch", [a, b]),
    {ok, Batch} = nestd_queue:pull_batch("v12batch", 2),
    ?assertEqual(2, length(Batch)),
    [{BId, _BBody, BToken} | _] = Batch,
    ok = nestd_queue:nack("v12batch", BId, BToken),
    ?assertMatch({error, _}, nestd_queue:ack("v12batch", BId, BToken)),
    ok.

%% ---------------- HTTP fuzz ----------------

raw_http(Payload) -> raw_http(Payload, 3000).
raw_http(Payload, Timeout) ->
    {ok, S} = gen_tcp:connect("127.0.0.1", nestd_http:port(),
                              [binary, {active, false}]),
    ok = gen_tcp:send(S, Payload),
    Resp = recv_all(S, <<>>, Timeout),
    gen_tcp:close(S),
    Resp.
recv_all(S, Acc, Timeout) ->
    case gen_tcp:recv(S, 0, Timeout) of
        {ok, D} -> recv_all(S, <<Acc/binary, D/binary>>, Timeout);
        _ -> Acc
    end.
status_of(<<>>) -> empty;
status_of(Resp) ->
    case binary:split(Resp, <<" ">>, [global]) of
        [<<"HTTP/1.1">>, Code | _] -> binary_to_integer(Code);
        _ -> {garbage, Resp}
    end.
health_ok() ->
    200 = status_of(raw_http(<<"GET /health HTTP/1.1\r\n"
                               "Host: x\r\n\r\n">>)),
    ok.

http_fuzz_corpus() ->
    HttpPid = whereis(nestd_http),
    Auth = list_to_binary(auth_hdr()),
    Cases =
        [{400, <<"GET /health HTTP/9.9\r\nHost: x\r\n\r\n">>},
         {400, <<"GET http://evil.example/health HTTP/1.1\r\n"
                 "Host: x\r\n\r\n">>},
         {400, <<"GET /health HTTP/1.1\r\nHost: x\r\n"
                 "GarbageLine\r\n\r\n">>},
         {400, <<"GET /health HTTP/1.1\r\nHost: x\r\n"
                 " folded\r\n\r\n">>},
         {400, <<"G@T /health HTTP/1.1\r\nHost: x\r\n\r\n">>},
         {400, <<"GET /hea", 0, "lth HTTP/1.1\r\nHost: x\r\n\r\n">>},
         {400, <<"GET /health HTTP/1.1\r\nHost: x\r\nHost: y\r\n\r\n">>},
         {400, <<"POST /cell/agent/x/message HTTP/1.1\r\nHost: x\r\n",
                 Auth/binary,
                 "Transfer-Encoding: chunked\r\n"
                 "Content-Length: 2\r\n\r\n{}">>},
         {400, <<"POST /cell/agent/x/message HTTP/1.1\r\nHost: x\r\n",
                 Auth/binary,
                 "Content-Length: 2\r\nContent-Length: 2\r\n\r\n{}">>},
         {400, <<"POST /cell/agent/x/message HTTP/1.1\r\nHost: x\r\n",
                 Auth/binary, "Content-Length: -1\r\n\r\n">>},
         {400, <<"POST /cell/agent/x/message HTTP/1.1\r\nHost: x\r\n",
                 Auth/binary, "Content-Length: 05\r\n\r\n{}">>},
         {413, <<"POST /cell/agent/x/message HTTP/1.1\r\nHost: x\r\n",
                 Auth/binary,
                 "Content-Length: 999999999\r\n\r\n">>},
         {400, iolist_to_binary(
                 ["GET /health HTTP/1.1\r\nHost: x\r\nX-Big: ",
                  binary:copy(<<"a">>, 70000), "\r\n\r\n"])},
         {400, iolist_to_binary(
                 ["GET /health HTTP/1.1\r\nHost: x\r\n",
                  [["X-H", integer_to_binary(I), ": v\r\n"]
                   || I <- lists:seq(1, 150)], "\r\n"])},
         {400, <<"GET /kv/ns/%2e%2e HTTP/1.1\r\nHost: x\r\n",
                 Auth/binary, "\r\n">>},
         {400, <<"GET /kv/ns/a%2fb HTTP/1.1\r\nHost: x\r\n",
                 Auth/binary, "\r\n">>},
         {401, <<"GET /kv/ns/k HTTP/1.1\r\nHost: x\r\n\r\n">>},
         {404, <<"GET /nope HTTP/1.1\r\nHost: x\r\n",
                 Auth/binary, "\r\n">>},
         {200, <<"GET /health HTTP/1.0\r\n\r\n">>}],
    [begin Resp = raw_http(Payload),
           case status_of(Resp) of
               Expected -> ok;
               Other -> error({http_fuzz, Expected, Other, Resp})
           end
     end || {Expected, Payload} <- Cases],
    %% Random garbage connections: daemon survives.
    rand:seed(exsplus, {99, 7, 13}),
    [begin {ok, S} = gen_tcp:connect("127.0.0.1", nestd_http:port(),
                                     [binary, {active, false}]),
           gen_tcp:send(S, crypto:strong_rand_bytes(256)),
           gen_tcp:close(S)
     end || _ <- lists:seq(1, 100)],
    timer:sleep(300),
    ok = health_ok(),
    ?assertEqual(HttpPid, whereis(nestd_http)),
    %% Slow-loris / LF-only: total deadline closes the conn.
    application:set_env(nestd, http_deadline_ms, 400),
    try
        [begin T0 = erlang:monotonic_time(millisecond),
               Resp = raw_http(Payload, 3000),
               Elapsed = erlang:monotonic_time(millisecond) - T0,
               ?assertEqual(empty, status_of(Resp)),
               ?assert(Elapsed < 2500)
         end || Payload <- [<<"GET /health HTTP/1.1\r\nHost: x">>,
                            <<"GET /health HTTP/1.1\nHost: x\n\n">>]]
    after
        application:unset_env(nestd, http_deadline_ms)
    end,
    ok = health_ok(),
    ?assertEqual(HttpPid, whereis(nestd_http)),
    ok.

http_req(Method, Path, Hdr, Body) ->
    Payload = iolist_to_binary(
                [Method, " ", Path, " HTTP/1.1\r\nHost: x\r\n", Hdr,
                 "Content-Type: application/json\r\n"
                 "Content-Length: ", integer_to_binary(byte_size(Body)),
                 "\r\n\r\n", Body]),
    Resp = raw_http(Payload),
    {status_of(Resp), Resp}.

http_route_errors_typed() ->
    Auth = auth_hdr(),
    %% SQL unique violation: typed 400, not an empty crash reply.
    ok = nestd_sql:create_table("httpdb", "t"),
    ok = nestd_sql:create_index("httpdb", "t", <<"id">>,
                                #{unique => true}),
    {200, _} = http_req("POST", "/sql/httpdb/t", Auth,
                        <<"{\"id\":1}">>),
    {400, DupResp} = http_req("POST", "/sql/httpdb/t", Auth,
                              <<"{\"id\":1}">>),
    ?assert(binary:match(DupResp, <<"unique_violation">>) =/= nomatch),
    {400, _} = http_req("POST", "/sql/httpdb/t", Auth, <<"[1,2]">>),
    {400, _} = http_req("POST", "/sql/httpdb/t", Auth, <<"{bad">>),
    %% Corrupt KV over HTTP: 503 on get/put/delete.
    ok = nestd_kv:put("httpns", "k", <<"v">>),
    ok = file:write_file(dir() ++ "/kv/httpns/k", <<"garbage">>),
    {503, _} = http_req("GET", "/kv/httpns/k", Auth, <<>>),
    {503, _} = http_req("PUT", "/kv/httpns/k", Auth,
                        <<"{\"value\":\"x\"}">>),
    {503, _} = http_req("DELETE", "/kv/httpns/k", Auth, <<>>),
    %% PUT with non-object JSON: 400, not crash.
    {400, _} = http_req("PUT", "/kv/httpns/k2", Auth, <<"[1]">>),
    %% Operator args must be all strings.
    {400, _} = http_req("POST", "/operator/cli", oper_hdr(),
                        <<"{\"args\":[\"version\",123]}">>),
    {200, _} = http_req("POST", "/operator/cli", oper_hdr(),
                        <<"{\"args\":[\"version\"]}">>),
    %% Queue push/pull/ack token flow over HTTP.
    {200, _} = http_req("POST", "/queue/v12http/push", Auth,
                        <<"{\"message\":\"job\"}">>),
    {200, PullResp} = http_req("POST", "/queue/v12http/pull", Auth,
                               <<"{}">>),
    [_, PullBody] = binary:split(PullResp, <<"\r\n\r\n">>),
    #{<<"id">> := QId, <<"delivery_token">> := QToken} =
        nestd_json:decode(PullBody),
    AckBody = nestd_json:encode(#{id => QId,
                                  delivery_token => QToken}),
    {200, _} = http_req("POST", "/queue/v12http/ack", Auth, AckBody),
    {404, _} = http_req("POST", "/queue/v12http/ack", Auth, AckBody),
    ok = health_ok(),
    ok.

%% ---------------- WS fuzz ----------------

masked_frame(Op, Payload, Fin) ->
    First = (case Fin of true -> 16#80; false -> 0 end) bor Op,
    masked_raw(First, Payload).
masked_raw(First, Payload) ->
    Len = byte_size(Payload),
    Head = if Len < 126 -> <<First, (16#80 bor Len)>>;
              Len < 65536 -> <<First, 16#FE, Len:16>>;
              true -> <<First, 16#FF, Len:64>>
           end,
    <<Head/binary, 0, 0, 0, 0, Payload/binary>>.

ws_handshake(Path, Extra) -> ws_handshake(Path, Extra, "GET", "13",
                                          base64:encode(
                                            crypto:strong_rand_bytes(16))).
ws_handshake(Path, Extra, Method, Version, Key) ->
    {ok, S} = gen_tcp:connect("127.0.0.1", nestd_ws:port(),
                              [binary, {active, false}]),
    Req = iolist_to_binary(
            [Method, " ", Path, " HTTP/1.1\r\nHost: 127.0.0.1\r\n",
             Extra,
             "Sec-WebSocket-Key: ", Key, "\r\n",
             case Version of
                 none -> "";
                 V -> ["Sec-WebSocket-Version: ", V, "\r\n"]
             end,
             "\r\n"]),
    ok = gen_tcp:send(S, Req),
    Resp = case gen_tcp:recv(S, 0, 3000) of
               {ok, D} -> D;
               _ -> <<>>
           end,
    {S, Resp}.
ws_good(Path) ->
    ws_handshake(Path,
                 "Upgrade: websocket\r\nConnection: Upgrade\r\n" ++
                 auth_hdr()).
%% Collect server frames until close frame / socket close / timeout.
ws_frames(S) -> ws_frames(S, <<>>, []).
ws_frames(S, Buf, Acc) ->
    case nestd_ws:decode_frame(Buf) of
        {ok, Op, Payload, Rest} ->
            case Op of
                8 -> lists:reverse([{Op, Payload} | Acc]);
                _ -> ws_frames(S, Rest, [{Op, Payload} | Acc])
            end;
        incomplete ->
            case gen_tcp:recv(S, 0, 3000) of
                {ok, D} -> ws_frames(S, <<Buf/binary, D/binary>>, Acc);
                _ -> lists:reverse(Acc)
            end;
        {error, _} -> lists:reverse(Acc)
    end.
ws_expect_close(Path, Frames) ->
    {S, Resp} = ws_good(Path),
    ?assert(binary:match(Resp, <<"101">>) =/= nomatch),
    [ok = gen_tcp:send(S, F) || F <- Frames],
    Got = ws_frames(S),
    gen_tcp:close(S),
    ?assertMatch([{8, <<1002:16>>} | _], lists:reverse(Got)),
    ok.

%% ---------------- security regressions (review flaws) ----------------

hmac_hdr(Secret, Method, Path, Body, Audience) ->
    Ts = erlang:system_time(second),
    Nonce = <<"sec-", (integer_to_binary(
                         erlang:unique_integer([positive])))/binary>>,
    Sig = nestd_auth:sign(Secret, Method, Path, Body, Ts, Nonce,
                          Audience),
    iolist_to_binary(
      ["x-nestd-ts: ", integer_to_binary(Ts), "\r\n",
       "x-nestd-nonce: ", Nonce, "\r\n",
       "x-nestd-signature: ", Sig, "\r\n"]).

security_regressions() ->
    DataSecret = list_to_binary(os:getenv("NESTD_DATA_TOKEN")),
    %% (4) Unauthenticated large body: 401 from the headers
    %% alone, body never sent.
    ?assertEqual(401, status_of(raw_http(
        <<"POST /cell/agent/x/message HTTP/1.1\r\nHost: x\r\n"
          "Content-Length: 60000000\r\n\r\n">>))),
    ?assertEqual(401, status_of(raw_http(
        <<"POST /cell/agent/x/message HTTP/1.1\r\nHost: x\r\n"
          "Authorization: Bearer <redacted>\r\n"
          "Content-Length: 60000000\r\n\r\n">>))),
    %% (4) Global in-flight body budget sheds with 503, then
    %% recovers once the reservation is released.
    application:set_env(nestd, max_inflight_body_bytes, 2048),
    try
        ok = nestd_http:reserve_body(2048),
        try
            {503, _} = http_req("PUT", "/kv/secns/k", auth_hdr(),
                                <<"{\"value\":\"x\"}">>)
        after nestd_http:release_body(2048) end,
        {200, _} = http_req("PUT", "/kv/secns/k", auth_hdr(),
                            <<"{\"value\":\"x\"}">>)
    after
        application:unset_env(nestd, max_inflight_body_bytes)
    end,
    %% (5)+(6) HMAC signs full path+query and node audience:
    %% exact request passes auth, tampered query / other node
    %% / query-less signature all fail.
    Path = <<"/kv/secns/k?x=1">>,
    Good = hmac_hdr(DataSecret, <<"GET">>, Path, <<>>,
                    nestd_auth:audience()),
    {200, _} = http_req("GET", "/kv/secns/k?x=1", Good, <<>>),
    {401, _} = http_req("GET", "/kv/secns/k?x=2", Good, <<>>),
    OtherNode = hmac_hdr(DataSecret, <<"GET">>, Path, <<>>,
                         <<"some-other-node">>),
    {401, _} = http_req("GET", "/kv/secns/k?x=1", OtherNode, <<>>),
    NoQuery = hmac_hdr(DataSecret, <<"GET">>, <<"/kv/secns/k">>,
                       <<>>, nestd_auth:audience()),
    {401, _} = http_req("GET", "/kv/secns/k?x=1", NoQuery, <<>>),
    %% (7) Operator secret file: concurrent first creation is
    %% race-safe, one secret, mode 0600.
    SavedStore = application:get_env(nestd, store_dir),
    SavedSecretEnv = os:getenv("NESTD_OPERATOR_SECRET"),
    SecDir = dir() ++ "-secstore",
    os:unsetenv("NESTD_OPERATOR_SECRET"),
    application:unset_env(nestd, operator_secret),
    application:set_env(nestd, store_dir, SecDir,
                        [{persistent, true}]),
    try
        Self = self(),
        [spawn(fun() -> Self ! {sec, (catch nestd_auth:secret())} end)
         || _ <- lists:seq(1, 20)],
        Secrets = [receive {sec, S} -> S
                   after 10000 -> error(secret_timeout) end
                   || _ <- lists:seq(1, 20)],
        [First | _] = Secrets,
        ?assert(is_binary(First) andalso byte_size(First) >= 32),
        ?assert(lists:all(fun(S) -> S =:= First end, Secrets)),
        {ok, Info} = file:read_file_info(nestd_auth:secret_file()),
        ?assertEqual(8#600, element(8, Info) band 8#777)
    after
        case SavedStore of
            {ok, V} -> application:set_env(nestd, store_dir, V,
                                           [{persistent, true}]);
            undefined -> application:unset_env(nestd, store_dir)
        end,
        case SavedSecretEnv of
            false -> os:unsetenv("NESTD_OPERATOR_SECRET");
            V2 -> os:putenv("NESTD_OPERATOR_SECRET", V2)
        end
    end,
    %% (8) Fast-path exit after delivery is outcome_unknown,
    %% never a resend; stale dead entry recovers via router.
    Counter = ets:new(sec_counter, [public, set]),
    ets:insert(Counter, {n, 0}),
    Fake = spawn(fun() ->
                     receive {'$gen_call', _From, {message, _}} ->
                             ets:update_counter(Counter, n, 1),
                             exit(boom)
                     end
                 end),
    Key = {"default", "sec8", "cell1"},
    ets:insert(nestd_router_reg, {Key, Fake,
                                  erlang:monotonic_time(millisecond)}),
    ?assertMatch({error, {outcome_unknown, _}},
                 nestd_router:send("sec8", "cell1", <<"hi">>)),
    ?assertEqual(1, ets:lookup_element(Counter, n, 2)),
    Dead = spawn(fun() -> ok end),
    timer:sleep(50),
    ets:insert(nestd_router_reg, {Key, Dead,
                                  erlang:monotonic_time(millisecond)}),
    {ok, S8} = nestd_router:send("sec8", "cell1", <<"hi">>),
    ?assertEqual(1, maps:get(count, S8)),
    ets:delete(Counter),
    %% (8b) Planned-stop race (ws park): a shed call queued
    %% ahead of a fast-path message stops the cell normal
    %% with the message unhandled. That exit must re-deliver
    %% via the router exactly once, not outcome_unknown.
    {ok, S8a} = nestd_router:send("sec8shed", "cell1", <<"one">>),
    ?assertEqual(1, maps:get(count, S8a)),
    [{_, ShedPid, _}] = ets:lookup(
                          nestd_router_reg,
                          {"default", "sec8shed", "cell1"}),
    true = erlang:suspend_process(ShedPid),
    Self8 = self(),
    spawn(fun() -> Self8 ! {shed8, (catch nestd_cell:shed(ShedPid))}
          end),
    timer:sleep(100),
    spawn(fun() -> Self8 ! {msg8, (catch nestd_router:send(
                                           "sec8shed", "cell1",
                                           <<"two">>))}
          end),
    timer:sleep(100),
    true = erlang:resume_process(ShedPid),
    receive {shed8, ok} -> ok
    after 10000 -> error(shed8_timeout) end,
    receive {msg8, {ok, S8b}} -> ?assertEqual(2, maps:get(count, S8b))
    after 10000 -> error(msg8_timeout) end,
    %% (12) Fast-path send stamps last access for LRU shed.
    [{Key, _Pid, Ts1}] = ets:lookup(nestd_router_reg, Key),
    timer:sleep(20),
    {ok, _} = nestd_router:send("sec8", "cell1", <<"again">>),
    [{Key, _Pid2, Ts2}] = ets:lookup(nestd_router_reg, Key),
    ?assert(Ts2 > Ts1),
    %% (9a) History byte cap: oversized message counts but is
    %% stored as a placeholder; combined history stays bounded.
    application:set_env(nestd, cell_history_max_bytes, 4096),
    try
        {ok, S9} = nestd_router:send(
                     "sec9", "cell1", binary:copy(<<"y">>, 100000)),
        ?assertEqual(1, maps:get(count, S9)),
        [#{<<"truncated">> := true, <<"bytes">> := BigBytes}] =
            maps:get(messages, S9),
        ?assert(BigBytes > 100000),
        [{ok, _} = nestd_router:send(
                     "sec9", "cell1", binary:copy(<<"z">>, 1000))
         || _ <- lists:seq(1, 20)],
        {ok, S9b} = nestd_router:get_state("sec9", "cell1"),
        ?assertEqual(21, maps:get(count, S9b)),
        HistBytes = erlang:external_size(maps:get(messages, S9b)) +
                    erlang:external_size(maps:get(inbox, S9b)),
        ?assert(HistBytes =< 8192)
    after
        application:unset_env(nestd, cell_history_max_bytes)
    end,
    %% (13) Guest output cap + total deadline; sqlite output
    %% cap with a healthy pool afterwards.
    application:set_env(nestd, guest_max_output_bytes, 4096),
    application:set_env(nestd, guest_exec_timeout_ms, 600),
    try
        Root = dir() ++ "-guestroot",
        {ok, Guest, GPort} = nestd_guest:start_server(
                               #{port => 0, root => Root}),
        try
            {ok, #{exit := 125, output := Out}} =
                nestd_guest:exec(
                  {"127.0.0.1", GPort},
                  "head -c 100000 /dev/zero | tr '\\0' x"),
            ?assert(byte_size(Out) =< 4096 + 64),
            ?assert(binary:match(Out, <<"truncated">>) =/= nomatch),
            T0 = erlang:monotonic_time(millisecond),
            {ok, #{exit := 124}} =
                nestd_guest:exec(
                  {"127.0.0.1", GPort},
                  "while true; do echo x; sleep 0.1; done"),
            ?assert(erlang:monotonic_time(millisecond) - T0 < 5000)
        after nestd_guest:stop_server(Guest) end
    after
        application:unset_env(nestd, guest_max_output_bytes),
        application:unset_env(nestd, guest_exec_timeout_ms)
    end,
    %% (14) Claim TTL follows lease_ttl_ms, matching renew.
    SavedTtl = application:get_env(nestd, lease_ttl_ms),
    application:set_env(nestd, lease_ttl_ms, 3600000),
    try
        {ok, 1} = nestd_fleet:claim_cell(
                    "sec14", "cell1", nestd_fleet:node_id()),
        {ok, Owner} = nestd_fleet:owner("sec14", "cell1"),
        Remaining = maps:get(expires_ms, Owner) -
                    erlang:system_time(millisecond),
        ?assert(Remaining > 3500000)
    after
        case SavedTtl of
            {ok, TtlV} -> application:set_env(nestd, lease_ttl_ms,
                                              TtlV);
            undefined -> application:unset_env(nestd, lease_ttl_ms)
        end,
        nestd_store:delete("cells/sec14/cell1/own")
    end,
    %% (11, cap only) Resident cap sheds LRU before activating
    %% a new cell; touched cell survives, shed cell's state
    %% persists for reactivation.
    application:set_env(nestd, max_resident_cells, 3),
    try
        {ok, _} = nestd_router:send("sec11", "a", <<"1">>),
        timer:sleep(5),
        {ok, _} = nestd_router:send("sec11", "b", <<"1">>),
        timer:sleep(5),
        {ok, _} = nestd_router:send("sec11", "a", <<"2">>),
        timer:sleep(5),
        {ok, _} = nestd_router:send("sec11", "c", <<"1">>),
        timer:sleep(5),
        {ok, _} = nestd_router:send("sec11", "d", <<"1">>),
        Resident = nestd_router:list_resident(),
        ?assert(length(Resident) =< 3),
        ?assert(lists:member({"sec11", "a"}, Resident)),
        ?assert(lists:member({"sec11", "d"}, Resident)),
        ?assertNot(lists:member({"sec11", "b"}, Resident))
    after
        application:unset_env(nestd, max_resident_cells)
    end,
    case nestd_sqlite:available() of
        true ->
            application:set_env(nestd, sqlite_max_output_bytes,
                                1024),
            try
                Db = dir() ++ "-sec.db",
                ?assertEqual({error, {output_too_large, 1024}},
                             nestd_sqlite:query(
                               Db, "SELECT hex(randomblob(10000))")),
                {ok, <<"1">>} = nestd_sqlite:query(Db, "SELECT 1")
            after
                application:unset_env(nestd,
                                      sqlite_max_output_bytes)
            end;
        false -> ok
    end,
    ok.

%% Flaws 10+11: async activation coalescing/non-blocking,
%% supervisor restart, planned-stop no-restart/no-lingering-sup,
%% delete during pending activation.
act_wait(Fun, Label) -> act_wait(Fun, Label, 400).
act_wait(_Fun, Label, 0) -> error({act_wait_timeout, Label});
act_wait(Fun, Label, N) ->
    case (catch Fun()) of
        true -> ok;
        _ -> timer:sleep(25), act_wait(Fun, Label, N - 1)
    end.

activation_supervision() ->
    %% Earlier suites leak a short lease_ttl_ms; a slow
    %% constructor must not expire its ownership claim here.
    SavedLease = application:get_env(nestd, lease_ttl_ms),
    application:set_env(nestd, lease_ttl_ms, 60000),
    try activation_supervision_body()
    after
        case SavedLease of
            {ok, V} -> application:set_env(nestd, lease_ttl_ms, V);
            undefined -> application:unset_env(nestd, lease_ttl_ms)
        end
    end.

activation_supervision_body() ->
    Self = self(),
    %% Slow constructor for A does not block B.
    ok = nestd_cell:register_constructor(
           "actslow",
           fun(_Ctx) ->
                   Self ! {ctor_started, self()},
                   receive release -> ok
                   after 10000 -> {error, ctor_timeout} end
           end),
    spawn(fun() -> Self ! {slow_a, (catch nestd_router:send(
                                           "actslow", "a", <<"1">>))}
          end),
    CtorPid = receive {ctor_started, P} -> P
              after 10000 -> error(ctor_not_started) end,
    {ok, SB} = nestd_router:send("actfast", "b", <<"1">>),
    ?assertEqual(1, maps:get(count, SB)),
    CtorPid ! release,
    receive {slow_a, {ok, SA}} -> ?assertEqual(1, maps:get(count, SA))
    after 10000 -> error(slow_a_timeout) end,
    ok = nestd_cell:unregister_constructor("actslow"),
    %% N concurrent first-touch same cell: one activation.
    Ctr = ets:new(act_ctr, [public, set]),
    ets:insert(Ctr, {n, 0}),
    ok = nestd_cell:register_constructor(
           "actconc",
           fun(_Ctx) -> ets:update_counter(Ctr, n, 1),
                        timer:sleep(300), ok end),
    Results = parallel(20, fun(_I) ->
                                   nestd_router:send("actconc", "c",
                                                     <<"m">>)
                           end),
    Counts = lists:sort([maps:get(count, St)
                         || {ok, St} <- Results]),
    case Counts =:= lists:seq(1, 20) of
        true -> ok;
        false -> error({actconc_results, Results})
    end,
    ?assertEqual(1, ets:lookup_element(Ctr, n, 2)),
    {ok, SC} = nestd_router:get_state("actconc", "c"),
    ?assertEqual(1, maps:get(activations, SC)),
    ok = nestd_cell:unregister_constructor("actconc"),
    ets:delete(Ctr),
    %% Activation failure: all queued callers error, retry works.
    Flag = ets:new(act_flag, [public, set]),
    ets:insert(Flag, {fail, true}),
    ok = nestd_cell:register_constructor(
           "actfail",
           fun(_Ctx) ->
                   case ets:lookup_element(Flag, fail, 2) of
                       true -> timer:sleep(200), {error, boom};
                       false -> ok
                   end
           end),
    FailResults = parallel(5, fun(_I) ->
                                      nestd_router:send("actfail", "f",
                                                        <<"m">>)
                              end),
    ?assert(lists:all(
              fun(R) -> case R of
                            {error, {constructor_failed, _, _, boom}} ->
                                true;
                            _ -> false
                        end end, FailResults)),
    ets:insert(Flag, {fail, false}),
    {ok, SF} = nestd_router:send("actfail", "f", <<"m">>),
    ?assertEqual(1, maps:get(count, SF)),
    ok = nestd_cell:unregister_constructor("actfail"),
    ets:delete(Flag),
    %% Abnormal kill: supervisor restarts, state preserved,
    %% restarted pid is the routed pid, counts continue once.
    {ok, _} = nestd_router:send("supkill", "k", <<"1">>),
    {ok, SK2} = nestd_router:send("supkill", "k", <<"2">>),
    ?assertEqual(2, maps:get(count, SK2)),
    {ok, #{pid := Pid1, sup := Sup1, state := resident}} =
        nestd_router:info("supkill", "k"),
    ?assert(is_pid(Sup1)),
    exit(Pid1, kill),
    act_wait(fun() ->
                     case nestd_router:info("supkill", "k") of
                         {ok, #{state := resident, pid := P2}} ->
                             P2 =/= Pid1;
                         _ -> false
                     end
             end, sup_restart),
    {ok, #{pid := Pid2, sup := Sup1}} =
        nestd_router:info("supkill", "k"),
    {ok, SK3} = nestd_router:send("supkill", "k", <<"3">>),
    ?assertEqual(3, maps:get(count, SK3)),
    ?assertEqual(2, maps:get(activations, SK3)),
    %% Explicit shed: no restart, no lingering supervisor,
    %% reactivation on next message works.
    {ok, 1} = nestd_router:shed("supkill", "k"),
    ?assertEqual(not_found, nestd_router:info("supkill", "k")),
    ?assertNot(is_process_alive(Pid2)),
    act_wait(fun() -> not is_process_alive(Sup1) end, sup_gone),
    {ok, SK4} = nestd_router:send("supkill", "k", <<"4">>),
    ?assertEqual(4, maps:get(count, SK4)),
    {ok, 1} = nestd_router:shed("supkill", "k"),
    %% Idle stop: no restart, no lingering supervisor.
    SavedIdle = application:get_env(nestd, idle_ms),
    application:set_env(nestd, idle_ms, 300),
    try
        {ok, _} = nestd_router:send("supidle", "i", <<"1">>),
        {ok, #{sup := SupI}} = nestd_router:info("supidle", "i"),
        act_wait(fun() ->
                         nestd_router:info("supidle", "i") =:= not_found
                 end, idle_shed),
        act_wait(fun() -> not is_process_alive(SupI) end,
                 idle_sup_gone)
    after
        case SavedIdle of
            {ok, V} -> application:set_env(nestd, idle_ms, V);
            undefined -> application:unset_env(nestd, idle_ms)
        end
    end,
    {ok, SI2} = nestd_router:send("supidle", "i", <<"2">>),
    ?assertEqual(2, maps:get(count, SI2)),
    %% Delete during pending activation: queued sender is
    %% cancelled, cell never resurrects, fresh send starts at 1.
    ok = nestd_cell:register_constructor(
           "actdelete",
           fun(_Ctx) ->
                   Self ! {del_ctor_started, self()},
                   receive release -> ok
                   after 10000 -> {error, ctor_timeout} end
           end),
    spawn(fun() -> Self ! {del_send, (catch nestd_router:send(
                                              "actdelete", "d",
                                              <<"1">>))}
          end),
    DelCtorPid = receive {del_ctor_started, P2} -> P2
                 after 10000 -> error(del_ctor_not_started) end,
    spawn(fun() -> Self ! {del_result,
                           (catch nestd_router:delete_cell(
                                    "actdelete", "d"))}
          end),
    timer:sleep(300),
    DelCtorPid ! release,
    receive {del_send, DelSend} ->
                ?assertMatch({error, {cell_deleted, _}}, DelSend)
    after 10000 -> error(del_send_timeout) end,
    receive {del_result, {ok, _}} -> ok
    after 10000 -> error(del_result_timeout) end,
    ok = nestd_cell:unregister_constructor("actdelete"),
    act_wait(fun() ->
                     nestd_router:info("actdelete", "d") =:= not_found
             end, delete_gone),
    {ok, SD} = nestd_router:send("actdelete", "d", <<"fresh">>),
    ?assertEqual(1, maps:get(count, SD)),
    ok.



%% Flaw 9b: incremental persist. Delta records + ack watermark
%% on the hot path; snapshot at activation/compaction/shed.
incremental_persist() ->
    SavedLease = application:get_env(nestd, lease_ttl_ms),
    SavedCompact = application:get_env(nestd,
                                       cell_delta_compact_after),
    application:set_env(nestd, lease_ttl_ms, 60000),
    application:set_env(nestd, cell_delta_compact_after, 1000),
    try incremental_persist_body()
    after
        restore_env(lease_ttl_ms, SavedLease),
        restore_env(cell_delta_compact_after, SavedCompact)
    end.

restore_env(Key, {ok, V}) -> application:set_env(nestd, Key, V);
restore_env(Key, undefined) -> application:unset_env(nestd, Key).

delta_keys(Class, Id) ->
    [K || K <- nestd_store:list("cells/" ++ Class ++ "/" ++ Id),
          string:find(K, "/delta/") =/= nomatch].

kill_cell(Pid) ->
    Ref = erlang:monitor(process, Pid),
    exit(Pid, kill),
    receive {'DOWN', Ref, process, Pid, _} -> ok
    after 10000 -> error(cell_kill_timeout) end.

incremental_persist_body() ->
    %% Crash recovery: 30 delta messages, kill without shed,
    %% dormant peek and reactivation are exact, no duplicates.
    {ok, P1} = nestd_cell:start("default", "delta1", "c"),
    [{ok, _} = nestd_cell:message(
                 P1, <<"m-", (integer_to_binary(I))/binary>>)
     || I <- lists:seq(1, 30)],
    ?assertEqual(30, length(delta_keys("delta1", "c"))),
    kill_cell(P1),
    {ok, Peek} = nestd_cell:peek_persisted("default", "delta1",
                                           "c"),
    ?assertEqual(30, maps:get(count, Peek)),
    ?assertEqual(30, length(maps:get(messages, Peek))),
    {ok, P2} = nestd_cell:start("default", "delta1", "c"),
    {ok, S31} = nestd_cell:message(P2, <<"m-31">>),
    ?assertEqual(31, maps:get(count, S31)),
    ?assertEqual(2, maps:get(activations, S31)),
    ?assertEqual(31, length(maps:get(messages, S31))),
    %% Init snapshot compacted the loaded deltas; only the
    %% post-reactivation delta remains.
    ?assertEqual(1, length(delta_keys("delta1", "c"))),
    ok = nestd_cell:shed(P2),
    ?assertEqual([], delta_keys("delta1", "c")),
    %% Compaction threshold: snapshot every 5, deltas cleaned.
    application:set_env(nestd, cell_delta_compact_after, 5),
    {ok, P3} = nestd_cell:start("default", "delta2", "c"),
    [{ok, _} = nestd_cell:message(P3, <<"x">>)
     || _ <- lists:seq(1, 12)],
    ?assertEqual(2, length(delta_keys("delta2", "c"))),
    kill_cell(P3),
    {ok, Peek2} = nestd_cell:peek_persisted("default", "delta2",
                                            "c"),
    ?assertEqual(12, maps:get(count, Peek2)),
    application:set_env(nestd, cell_delta_compact_after, 1000),
    %% Alarm dedup rides the delta: redelivery after crash
    %% still counts once.
    {ok, P4} = nestd_cell:start("default", "delta3", "c"),
    {ok, SA1} = nestd_cell:message(
                  P4, {nestd_alarm, <<"d1">>, <<"alarm-x">>}),
    ?assertEqual(1, maps:get(count, SA1)),
    {ok, SA2} = nestd_cell:message(
                  P4, {nestd_alarm, <<"d1">>, <<"alarm-x">>}),
    ?assertEqual(1, maps:get(count, SA2)),
    kill_cell(P4),
    {ok, P5} = nestd_cell:start("default", "delta3", "c"),
    {ok, SA3} = nestd_cell:message(
                  P5, {nestd_alarm, <<"d1">>, <<"alarm-x">>}),
    ?assertEqual(1, maps:get(count, SA3)),
    ok = nestd_cell:shed(P5),
    %% Constructor custom keys survive delta + compaction.
    ok = nestd_cell:register_constructor(
           "delta4",
           fun(#{state := St}) ->
                   {ok, St#{custom => maps:get(custom, St,
                                                keep)}}
           end),
    application:set_env(nestd, cell_delta_compact_after, 3),
    {ok, P6} = nestd_cell:start("default", "delta4", "c"),
    [{ok, _} = nestd_cell:message(P6, <<"y">>)
     || _ <- lists:seq(1, 7)],
    kill_cell(P6),
    {ok, P7} = nestd_cell:start("default", "delta4", "c"),
    {ok, S7} = nestd_cell:get_state(P7),
    ?assertEqual(7, maps:get(count, S7)),
    ?assertEqual(keep, maps:get(custom, S7)),
    ok = nestd_cell:shed(P7),
    ok = nestd_cell:unregister_constructor("delta4"),
    application:set_env(nestd, cell_delta_compact_after, 1000),
    %% Oversized message: placeholder delta recovers exact.
    SavedBytes = application:get_env(nestd,
                                     cell_history_max_bytes),
    application:set_env(nestd, cell_history_max_bytes, 4096),
    try
        {ok, P8} = nestd_cell:start("default", "delta5", "c"),
        Big = binary:copy(<<"b">>, 10000),
        {ok, _} = nestd_cell:message(P8, Big),
        kill_cell(P8),
        {ok, Peek5} = nestd_cell:peek_persisted(
                        "default", "delta5", "c"),
        ?assertEqual(1, maps:get(count, Peek5)),
        [Entry5] = maps:get(messages, Peek5),
        ?assertEqual(true, maps:get(<<"truncated">>, Entry5))
    after
        restore_env(cell_history_max_bytes, SavedBytes)
    end,
    %% Stale epoch: fenced delta write refused, unacked delta
    %% record never applied by the new owner epoch reader.
    {ok, P9} = nestd_cell:start("default", "delta6", "c"),
    [{ok, _} = nestd_cell:message(P9, <<"z">>)
     || _ <- lists:seq(1, 3)],
    {ok, #{epoch := Epoch6}} = nestd_fleet:owner("delta6", "c"),
    kill_cell(P9),
    {ok, _} = nestd_fleet:force_expire_cell("delta6", "c"),
    {ok, Epoch6b} = nestd_fleet:claim_cell("delta6", "c",
                                           "other-node"),
    ?assertEqual(Epoch6 + 1, Epoch6b),
    FakeRec = #{v => 1, epoch => Epoch6, count => 4,
                entry => <<"stale">>, alarm => none,
                prev => <<0:256>>},
    FakeSha = crypto:hash(sha256, term_to_binary(FakeRec)),
    ?assertMatch({error, {stale_epoch, _, _}},
                 nestd_fleet:write_delta_guarded_app(
                   "default", "delta6", "c", Epoch6, 4,
                   {nestd_delta, FakeRec, FakeSha},
                   {nestd_wm, Epoch6, <<0:256>>, 0, 4, FakeSha})),
    %% Even a directly planted unacked record is not applied:
    %% the watermark ack bound is 3.
    DeltaKey4 = "cells/delta6/c/epoch-" ++
                integer_to_list(Epoch6) ++
                "/delta/000000000004",
    {ok, _} = nestd_store:put(DeltaKey4,
                              {nestd_delta, FakeRec, FakeSha}),
    {ok, Peek6} = nestd_cell:peek_persisted("default", "delta6",
                                            "c"),
    ?assertEqual(3, maps:get(count, Peek6)),
    %% Delete cleans snapshot, deltas, watermark, ownership.
    {ok, _} = nestd_cell:delete_persisted("default", "delta6",
                                          "c"),
    ?assertEqual([], nestd_store:list("cells/delta6/c")),
    ?assertEqual(not_found,
                 nestd_cell:peek_persisted("default", "delta6",
                                           "c")),
    %% Gap in acked deltas: typed corrupt, never fresh state.
    {ok, P10} = nestd_cell:start("default", "delta7", "c"),
    [{ok, _} = nestd_cell:message(P10, <<"g">>)
     || _ <- lists:seq(1, 3)],
    {ok, #{epoch := Epoch7}} = nestd_fleet:owner("delta7", "c"),
    kill_cell(P10),
    GapKey = "cells/delta7/c/epoch-" ++
             integer_to_list(Epoch7) ++ "/delta/000000000002",
    ok = nestd_store:delete(GapKey),
    ?assertMatch({error, {corrupt_delta_gap, _, _, _, 2}},
                 nestd_cell:peek_persisted("default", "delta7",
                                           "c")),
    ?assertMatch({error, {corrupt_state, _}},
                 nestd_cell:start("default", "delta7", "c")),
    {ok, _} = nestd_cell:delete_persisted("default", "delta7",
                                          "c"),
    %% SQLite backend: same delta semantics, snapshot in
    %% SQLite, deltas through the fleet store.
    SavedBackend = application:get_env(nestd,
                                       cell_state_backend),
    application:set_env(nestd, cell_state_backend, sqlite),
    try
        {ok, P11} = nestd_cell:start("default", "delta8", "c"),
        [{ok, _} = nestd_cell:message(P11, <<"s">>)
         || _ <- lists:seq(1, 6)],
        kill_cell(P11),
        {ok, Peek8} = nestd_cell:peek_persisted(
                        "default", "delta8", "c"),
        ?assertEqual(6, maps:get(count, Peek8)),
        {ok, P12} = nestd_cell:start("default", "delta8", "c"),
        {ok, S12} = nestd_cell:message(P12, <<"s7">>),
        ?assertEqual(7, maps:get(count, S12)),
        ok = nestd_cell:shed(P12)
    after
        restore_env(cell_state_backend, SavedBackend)
    end,
    %% Bytes: history-heavy cell, one delta record vs the
    %% full snapshot state it replaces on the hot path.
    {ok, P13} = nestd_cell:start("default", "delta9", "c"),
    Chunk = binary:copy(<<"h">>, 1000),
    [{ok, _} = nestd_cell:message(P13, Chunk)
     || _ <- lists:seq(1, 50)],
    {ok, S13} = nestd_cell:get_state(P13),
    FullBytes = erlang:external_size(S13),
    {ok, #{epoch := Epoch9}} = nestd_fleet:owner("delta9", "c"),
    DeltaFile = filename:join(
                  [nestd_store:dir(), "cells", "delta9", "c",
                   "epoch-" ++ integer_to_list(Epoch9), "delta",
                   "000000000050"]),
    DeltaBytes = filelib:file_size(DeltaFile),
    io:format("delta bytes: full_state=~p delta_record=~p~n",
              [FullBytes, DeltaBytes]),
    ?assert(DeltaBytes * 10 < FullBytes),
    ok = nestd_cell:shed(P13),
    ok.

ws_fuzz_corpus() ->
    WsPid = whereis(nestd_ws),
    %% Pure decoder protocol corpus.
    ProtoBad = [masked_raw(16#C1, <<>>),          %% RSV1 set
                masked_raw(16#83, <<>>),          %% bad opcode
                masked_raw(16#09, <<>>),          %% fragmented ping
                masked_frame(9, binary:copy(<<"x">>, 126), true),
                <<16#81, 16#FE, 5:16, 0,0,0,0, "hello">>,  %% nonminimal
                masked_frame(8, <<65>>, true)],   %% close 1 byte
    [?assertMatch({error, {protocol, _}}, nestd_ws:decode_frame2(F))
     || F <- ProtoBad],
    ?assertMatch({error, frame_too_large},
                 nestd_ws:decode_frame2(
                   <<16#82, 16#FF, (1 bsl 40):64, 0,0,0,0>>)),
    rand:seed(exsplus, {5, 6, 7}),
    [case (catch nestd_ws:decode_frame2(
                   crypto:strong_rand_bytes(rand:uniform(64)))) of
         incomplete -> ok;
         {ok, _, _} -> ok;
         {error, frame_too_large} -> ok;
         {error, {protocol, _}} -> ok;
         Other -> error({ws_fuzz, Other})
     end || _ <- lists:seq(1, 2000)],
    %% Handshake corpus: none of these may upgrade.
    BadHandshakes =
        [fun() -> ws_handshake("/ws/agent/v12", auth_hdr()) end,
         fun() -> ws_handshake("/ws/agent/v12",
                               "Upgrade: websocket\r\n"
                               "Connection: Upgrade\r\n") end,
         fun() -> ws_handshake("/ws/agent/v12",
                               "Upgrade: websocket\r\n"
                               "Connection: Upgrade\r\n" ++ auth_hdr(),
                               "POST", "13",
                               base64:encode(
                                 crypto:strong_rand_bytes(16))) end,
         fun() -> ws_handshake("/ws/agent/v12",
                               "Upgrade: websocket\r\n"
                               "Connection: Upgrade\r\n" ++ auth_hdr(),
                               "GET", "12",
                               base64:encode(
                                 crypto:strong_rand_bytes(16))) end,
         fun() -> ws_handshake("/ws/agent/v12",
                               "Upgrade: websocket\r\n"
                               "Connection: Upgrade\r\n" ++ auth_hdr(),
                               "GET", "13", "not-base64!!") end,
         fun() -> ws_handshake("/ws/agent/v12",
                               "Upgrade: websocket\r\n"
                               "Connection: Upgrade\r\n" ++ auth_hdr(),
                               "GET", "13",
                               base64:encode(<<"short">>)) end,
         fun() -> ws_handshake("/ws/agent/%2e%2e",
                               "Upgrade: websocket\r\n"
                               "Connection: Upgrade\r\n" ++ auth_hdr())
         end],
    [begin {S, Resp} = F(),
           ?assertEqual(nomatch, binary:match(Resp, <<"101">>)),
           gen_tcp:close(S)
     end || F <- BadHandshakes],
    %% Live protocol violations close 1002.
    ok = ws_expect_close("/ws/agent/v12a",
                         [nestd_ws:text_frame(<<"hi">>)]),
    ok = ws_expect_close("/ws/agent/v12b", [masked_raw(16#83, <<>>)]),
    ok = ws_expect_close("/ws/agent/v12c",
                         [masked_frame(0, <<"orphan">>, true)]),
    ok = ws_expect_close("/ws/agent/v12d",
                         [masked_frame(1, <<"hel">>, false),
                          masked_frame(1, <<"lo">>, true)]),
    ok = ws_expect_close("/ws/agent/v12e",
                         [masked_frame(9, binary:copy(<<"x">>, 126),
                                       true)]),
    %% Valid flow still works: text echo + ping/pong + close.
    {S, Resp} = ws_good("/ws/agent/v12ok"),
    ?assert(binary:match(Resp, <<"101">>) =/= nomatch),
    ok = gen_tcp:send(S, masked_frame(1, <<"hello">>, true)),
    ok = gen_tcp:send(S, masked_frame(9, <<"pingdata">>, true)),
    ok = gen_tcp:send(S, masked_frame(8, <<1000:16>>, true)),
    Frames = ws_frames(S),
    gen_tcp:close(S),
    ?assertMatch([{1, _}, {10, <<"pingdata">>}, {8, <<1000:16>>}],
                 Frames),
    %% Trickled handshake bounded by total deadline.
    application:set_env(nestd, ws_handshake_deadline_ms, 400),
    try
        {ok, S2} = gen_tcp:connect("127.0.0.1", nestd_ws:port(),
                                   [binary, {active, false}]),
        ok = gen_tcp:send(S2, <<"GET /ws/agent/slow HTTP/1.1\r\n">>),
        T0 = erlang:monotonic_time(millisecond),
        Result = gen_tcp:recv(S2, 0, 3000),
        Elapsed = erlang:monotonic_time(millisecond) - T0,
        ?assertMatch({error, _}, Result),
        ?assert(Elapsed < 2500),
        gen_tcp:close(S2)
    after
        application:unset_env(nestd, ws_handshake_deadline_ms)
    end,
    ok = health_ok(),
    ?assertEqual(WsPid, whereis(nestd_ws)),
    ok.

%% ---------------- kill -9 / disk full (subprocess) ----------------

ebin_dir() -> filename:dirname(code:which(nestd_store)).

spawn_writer(Eval, LogPath) ->
    Cmd = "erl -noshell -pa " ++ ebin_dir() ++ " -eval '" ++ Eval ++
          "' >" ++ LogPath ++ " 2>&1 & echo $!",
    Pid = string:trim(os:cmd(Cmd)),
    ?assert(Pid =/= ""),
    Pid.
kill9(Pid) ->
    os:cmd("kill -9 " ++ Pid ++ " 2>/dev/null"),
    wait_dead(Pid, 100).
wait_dead(_Pid, 0) -> ok;
wait_dead(Pid, N) ->
    case os:cmd("kill -0 " ++ Pid ++ " 2>/dev/null; echo $?") of
        "0\n" -> timer:sleep(20), wait_dead(Pid, N - 1);
        _ -> ok
    end.

kill9_during_writes() ->
    [kill9_round(R) || R <- [1, 2]],
    kill9_cas_round(),
    ok.

kill9_round(Round) ->
    Base = dir() ++ "-kill9-" ++ integer_to_list(Round),
    Store = Base ++ "/store",
    Ack = Base ++ "/ack.log",
    ok = filelib:ensure_dir(Ack),
    Eval = "application:load(nestd), "
           "application:set_env(nestd, store_dir, \"" ++ Store ++ "\"), "
           "_ = nestd_sql:create_table(\"chaosdb\", \"t\"), "
           "(fun Loop(N) -> "
           "{ok,_} = nestd_store:put(\"chaos/key\", "
           "#{seq => N, pad => binary:copy(<<\"x\">>, 4096)}), "
           "ok = nestd_kv:put(\"chaos\", \"k\", integer_to_binary(N)), "
           "{ok,_} = nestd_sql:insert(\"chaosdb\", \"t\", "
           "#{<<\"seq\">> => N}), "
           "{ok,F} = file:open(\"" ++ Ack ++ "\", [append, raw]), "
           "ok = file:write(F, integer_to_binary(N)), "
           "ok = file:write(F, <<10>>), ok = file:sync(F), "
           "ok = file:close(F), Loop(N+1) end)(1).",
    Pid = spawn_writer(Eval, Base ++ "/writer.log"),
    timer:sleep(400 + Round * 200),
    ok = kill9(Pid),
    %% Last acked seq: every acked write is durable, at most
    %% one in-flight (unacked) write may also be present, and
    %% nothing is torn. Verified in a fresh subprocess so the
    %% running daemon's store_dir (and fleet lease) is untouched.
    {ok, AckBin} = file:read_file(Ack),
    Acked = [binary_to_integer(L)
             || L <- binary:split(AckBin, <<"\n">>, [global]),
                L =/= <<>>],
    ?assert(Acked =/= []),
    A = lists:last(Acked),
    ?assertEqual(lists:seq(1, A), Acked),
    Verify = "application:load(nestd), "
             "application:set_env(nestd, store_dir, \"" ++ Store ++ "\"), "
             "{ok,_,#{seq := S, pad := Pad}} = "
             "nestd_store:get(\"chaos/key\"), "
             "{ok,Kv} = nestd_kv:get(\"chaos\", \"k\"), "
             "{ok,Rows} = nestd_sql:select(\"chaosdb\", \"t\"), "
             "Seqs = [maps:get(<<\"seq\">>,R) || R <- Rows], "
             "io:format(\"VERIFY store=~p pad=~p kv=~s sqln=~p "
             "sqlok=~p~n\", "
             "[S, Pad =:= binary:copy(<<\"x\">>,4096), Kv, "
             "length(Seqs), Seqs =:= lists:seq(1, length(Seqs))]), "
             "halt(0).",
    Out = os:cmd("erl -noshell -pa " ++ ebin_dir() ++
                 " -eval '" ++ Verify ++ "'"),
    {match, [SS, PadS, KS, MS, SqlOk]} =
        re:run(Out, "VERIFY store=([0-9]+) pad=(true|false) "
                    "kv=([0-9]+) sqln=([0-9]+) sqlok=(true|false)",
               [{capture, all_but_first, list}]),
    S = list_to_integer(SS), K = list_to_integer(KS),
    M = list_to_integer(MS),
    ?assertEqual("true", PadS),
    ?assertEqual("true", SqlOk),
    ?assert(S >= A andalso S =< A + 1),
    ?assert(K >= A andalso K =< A + 1),
    ?assert(M >= A andalso M =< A + 1),
    io:format("v12 kill9 round ~p acked=~p store=~p kv=~p sql=~p~n",
              [Round, A, S, K, M]),
    ok.

kill9_cas_round() ->
    Base = dir() ++ "-kill9-cas",
    Store = Base ++ "/store",
    ok = filelib:ensure_dir(Store ++ "/x"),
    Init = "application:load(nestd), "
           "application:set_env(nestd, store_dir, \"" ++ Store ++ "\"), "
           "{ok,1} = nestd_store:put_cas(\"cas/key\", 1, none), "
           "halt(0).",
    _ = os:cmd("erl -noshell -pa " ++ ebin_dir() ++
               " -eval '" ++ Init ++ "'"),
    Eval = "application:load(nestd), "
           "application:set_env(nestd, store_dir, \"" ++ Store ++ "\"), "
           "(fun Loop() -> "
           "{ok,V,_} = nestd_store:get(\"cas/key\"), "
           "case nestd_store:put_cas(\"cas/key\", V, V) of "
           "{ok,_} -> Loop(); {error,conflict} -> Loop(); "
           "E -> io:format(\"CASERR ~p~n\", [E]), "
           "timer:sleep(10), Loop() end end)().",
    Pid = spawn_writer(Eval, Base ++ "/writer.log"),
    timer:sleep(500),
    ok = kill9(Pid),
    %% Whether or not the kill landed inside the lock, CAS must
    %% work immediately after (dead-owner lock steal).
    Verify = "application:load(nestd), "
             "application:set_env(nestd, store_dir, \"" ++ Store ++ "\"), "
             "{ok,V,_} = nestd_store:get(\"cas/key\"), "
             "T0 = erlang:monotonic_time(millisecond), "
             "R = nestd_store:put_cas(\"cas/key\", 999999, V), "
             "io:format(\"CASRECOVER v=~p r=~p ms=~p~n\", "
             "[V, R, erlang:monotonic_time(millisecond)-T0]), "
             "halt(0).",
    Out = os:cmd("erl -noshell -pa " ++ ebin_dir() ++
                 " -eval '" ++ Verify ++ "'"),
    {match, [VS, RS, MsS]} =
        case re:run(Out, "CASRECOVER v=([0-9]+) r=\\{ok,([0-9]+)\\} "
                         "ms=([0-9]+)",
                    [{capture, all_but_first, list}]) of
            {match, _} = M -> M;
            nomatch -> error({cas_recover_failed, Out})
        end,
    ?assertEqual(list_to_integer(VS) + 1, list_to_integer(RS)),
    ?assert(list_to_integer(MsS) < 5000),
    io:format("v12 kill9 cas recovered at version ~s in ~sms~n",
              [VS, MsS]),
    ok.

restore_store_dir({ok, V}) ->
    application:set_env(nestd, store_dir, V, [{persistent,true}]);
restore_store_dir(undefined) ->
    application:unset_env(nestd, store_dir).

disk_full_typed() ->
    %% RLIMIT_FSIZE with SIGXFSZ ignored: writes fail efbig
    %% (same typed path as enospc). Big write must error typed,
    %% leave no visible/torn value and no tmp orphan, and the
    %% store must keep working for small writes.
    Base = dir() ++ "-diskfull",
    Store = Base ++ "/store",
    ok = filelib:ensure_dir(Store ++ "/x"),
    Eval = "application:load(nestd), "
           "application:set_env(nestd, store_dir, \"" ++ Store ++ "\"), "
           "io:format(\"BIG ~p~n\", [nestd_store:put(\"big\", "
           "binary:copy(<<\"y\">>, 200000))]), "
           "io:format(\"GETBIG ~p~n\", [nestd_store:get(\"big\")]), "
           "io:format(\"SMALL ~p~n\", [nestd_store:put(\"small\", v)]), "
           "halt(0).",
    Cmd = "bash -c 'trap \"\" XFSZ; ulimit -f 16; exec erl -noshell "
          "-pa " ++ ebin_dir() ++ " -eval '\\''" ++ Eval ++ "'\\'''",
    Out = os:cmd(Cmd),
    ?assert(string:find(Out, "store_write") =/= nomatch),
    ?assert(string:find(Out, "GETBIG not_found") =/= nomatch),
    ?assert(string:find(Out, "SMALL {ok,") =/= nomatch),
    {ok, Names} = file:list_dir(Store),
    ?assertNot(lists:any(fun(N) -> string:find(N, ".tmp.") =/= nomatch
                         end, Names)),
    ok.
