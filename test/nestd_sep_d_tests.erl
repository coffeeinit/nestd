%% sep-D larger suite (v1.3.1): CLI dispatch all groups + daemon
%% operator + fast-script subprocesses; assets traversal/content
%% types + multiapp isolation (100 apps); agent mock turns/stream +
%% worker pool JS/Python/WASM dispatch, crash isolation, stress;
%% store CAS/list/corrupt + LTX/snap/parquet large roundtrips.
%% Each run_* is standalone: fresh store/assets dirs, fresh ports,
%% scrubbed NESTD_* env, app restarted. Run each in a fresh process:
%%   erl -noshell -pa ebin -eval 'ok=nestd_sep_d_tests:run_cli(),halt(0).'
-module(nestd_sep_d_tests).
-export([run_cli/0, run_assets_multiapp/0, run_agent_workers/0,
         run_store_ltx_snap/0]).
-define(assertEqual(E,A), (fun() -> bump(),
    case (A) =:= (E) of true -> ok;
        false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> bump(),
    case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertMatch(Pat,Expr), (fun() -> bump(),
    case (Expr) of Pat -> ok;
        Other -> error({assertMatch, ?LINE, Other}) end end)()).

bump() -> put(sepd_checks, case get(sepd_checks) of
                               undefined -> 1; N -> N + 1 end).

%% ---------------- fresh env harness ----------------
fresh(Tag, HttpPort) ->
    _ = (catch application:stop(nestd)),
    timer:sleep(150),
    Uniq = os:getpid() ++ "-" ++
           integer_to_list(erlang:system_time(microsecond)),
    Dir = "/tmp/nestd-sepd-" ++ Tag ++ "-" ++ Uniq,
    Assets = Dir ++ "-assets",
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    ok = filelib:ensure_dir(filename:join(Assets, "x")),
    [os:unsetenv(V) || V <- ["NESTD_CONFIG","NESTD_BIND",
        "NESTD_OPERATOR_AUTH","NESTD_DATA_AUTH","NESTD_HTTP_PORT",
        "NESTD_WS_PORT","NESTD_TLS_PORT","NESTD_TLS_CERT_FILE",
        "NESTD_TLS_KEY_FILE","NESTD_STORE_BACKEND","NESTD_STORE_DIR",
        "NESTD_BUCKET","NESTD_BUCKET_ACCESS","NESTD_BUCKET_ENDPOINT",
        "NESTD_BUCKET_REGION","NESTD_BUCKET_SECRET","NESTD_DAEMON",
        "NESTD_WS_ORIGINS","NESTD_CONTAINER_OPERATOR_OPTS",
        "NESTD_SECRET_KEY"]],
    [os:unsetenv("NESTD_FEATURE_" ++ string:uppercase(atom_to_list(F)))
     || F <- nestd_features:known()],
    os:putenv("NESTD_OPERATOR_SECRET", "sepd-operator-secret-0123456789"),
    os:putenv("NESTD_DATA_TOKEN", "sepd-data-token-0123456789abcdef"),
    os:putenv("NESTD_OPERATOR_TOKEN", "sepd-operator-token-0123456789a"),
    os:putenv("NESTD_ADMIN_TOKEN", "sepd-admin-token-0123456789abcde"),
    os:putenv("NESTD_ALLOW_FAKE", "1"),
    _ = application:load(nestd),
    Set = fun(K, V) -> application:set_env(nestd, K, V,
                                           [{persistent, true}]) end,
    Set(store_dir, Dir), Set(assets_dir, Assets),
    Set(http_port, HttpPort), Set(ws_port, HttpPort + 1),
    Set(data_auth, true),
    Set(idle_ms, 600000), Set(lease_ttl_ms, 10000),
    Set(node_id, "sepd-" ++ Tag),
    [application:unset_env(nestd, K) ||
        K <- [features, rpc_bindings, data_token, operator_token,
              admin_token, secret_store_key, peer_secret,
              control_secret, tls_port, tls_cert_file, tls_key_file]],
    {ok, _} = application:ensure_all_started(nestd),
    put(sepd_dir, Dir), put(sepd_assets, Assets),
    put(sepd_http, HttpPort), put(sepd_checks, 0),
    Dir.

cleanup() ->
    _ = (catch application:stop(nestd)),
    timer:sleep(100),
    _ = file:del_dir_r(get(sepd_dir)),
    _ = file:del_dir_r(get(sepd_assets)),
    ok.

suite(Name, Tag, Port, Fun) ->
    fresh(Tag, Port),
    try Fun() of
        ok ->
            io:format("sepd ~p: PASS (~p checks)~n",
                      [Name, get(sepd_checks)]),
            cleanup(), ok
    catch C:R:St ->
            io:format("sepd ~p: FAIL ~p:~p~n~p~n", [Name, C, R, St]),
            cleanup(),
            error({sepd_failed, Name, C, R})
    end.

parallel(N, Fun) ->
    Self = self(),
    Pids = [spawn(fun() -> Self ! {sepd_done, self(), (catch Fun(I))} end)
            || I <- lists:seq(1, N)],
    [receive {sepd_done, Pid, R} -> R
     after 120000 -> error({parallel_timeout, Pid}) end || Pid <- Pids].

wait_until(Fun, Tries) ->
    case Fun() of
        true -> ok;
        false when Tries > 0 -> timer:sleep(50), wait_until(Fun, Tries - 1);
        false -> error(wait_until_timeout)
    end.

contains(Bin, Sub) when is_list(Bin) ->
    contains(iolist_to_binary(Bin), Sub);
contains(Bin, Sub) when is_list(Sub) ->
    contains(Bin, list_to_binary(Sub));
contains(Bin, Sub) -> binary:match(Bin, Sub) =/= nomatch.

repo_root() ->
    case code:which(nestd_cli) of
        P when is_list(P) ->
            Ebin = filename:dirname(P),
            case filename:basename(Ebin) of
                "ebin" -> filename:dirname(Ebin);
                _ -> element(2, file:get_cwd())
            end;
        _ -> element(2, file:get_cwd())
    end.

%% Run a shell command in repo root; {ExitCode, OutputBinary}.
sh(Cmd, Env) ->
    Port = open_port({spawn_executable, "/bin/sh"},
                     [{args, ["-c", Cmd]}, {cd, repo_root()},
                      {env, Env}, binary, exit_status,
                      stderr_to_stdout]),
    sh_collect(Port, <<>>).
sh_collect(Port, Acc) ->
    receive
        {Port, {data, D}} -> sh_collect(Port, <<Acc/binary, D/binary>>);
        {Port, {exit_status, Code}} -> {Code, Acc}
    after 60000 -> error({sh_timeout, Acc})
    end.

write_file(Path, Bin) ->
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Path, Bin).

%% ================= CLI =================
run_cli() -> suite(cli, "cli", 19401, fun cli_all/0).

cli_all() ->
    cli_parse(), cli_help_version(), cli_kv(), cli_queue(), cli_sql(),
    cli_object(), cli_deploy(), cli_cell_backup(), cli_operator(),
    cli_fast_scripts(), ok.

cli_parse() ->
    Cases = [
        {["dev"], dev}, {["diagnose"], diagnose},
        {["alarms"], alarms}, {["help"], help}, {["--help"], help},
        {["version"], version}, {["cell","list"], cell_list},
        {["cell","send","agent","a1","hi"], {cell_send,"agent","a1","hi"}},
        {["cell","inspect","agent","a1"], {cell_inspect,"agent","a1"}},
        {["cell","delete","agent","a1"], {cell_delete,"agent","a1"}},
        {["cell","gc","--dry-run"], cell_gc_dry_run},
        {["logs","agent","a1"], {logs,"agent","a1"}},
        {["deploy","/tmp/app"], {deploy,"/tmp/app"}},
        {["deploy","current"], deploy_current},
        {["deploy","rollback"], deploy_rollback},
        {["deploy","list"], deploy_list},
        {["deploy","prune","3"], {deploy_prune,3}},
        {["deploy","prune","0"], {deploy_prune,0}},
        {["kv","get","ns","k"], {kv_get,"ns","k"}},
        {["kv","put","ns","k","v"], {kv_put,"ns","k","v"}},
        {["kv","delete","ns","k"], {kv_delete,"ns","k"}},
        {["kv","list","ns"], {kv_list,"ns"}},
        {["queue","push","q","m"], {queue_push,"q","m"}},
        {["queue","pull","q"], {queue_pull,"q"}},
        {["queue","ack","q","7","tok"], {queue_ack,"q",<<"tok">>,7}},
        {["queue","nack","q","7","tok"], {queue_nack,"q",<<"tok">>,7}},
        {["queue","ack","q","7"], {queue_ack,"q",7}},
        {["queue","nack","q","7"], {queue_nack,"q",7}},
        {["queue","dlq","q"], {queue_dlq,"q"}},
        {["sql","tables","db"], {sql_tables,"db"}},
        {["sql","create-table","db","t"], {sql_create_table,"db","t"}},
        {["sql","select","db","t"], {sql_select,"db","t"}},
        {["sql","insert","db","t","{}"], {sql_insert,"db","t","{}"}},
        {["object","put","b","k","txt"], {object_put,"b","k","txt"}},
        {["object","get","b","k"], {object_get,"b","k"}},
        {["object","head","b","k"], {object_head,"b","k"}},
        {["object","list","b"], {object_list,"b"}},
        {["object","delete","b","k"], {object_delete,"b","k"}},
        {["backup","/tmp/f.snap"], {backup,"/tmp/f.snap"}},
        {["backup","restore","/tmp/f.snap","/tmp/out"],
         {backup_restore,"/tmp/f.snap","/tmp/out"}}],
    [?assertEqual({ok, Cmd}, nestd_cli:parse(Args))
     || {Args, Cmd} <- Cases],
    Bad = [[], ["bogus"], ["kv"], ["kv","get","ns"],
           ["kv","get","ns","k","extra"], ["cell"], ["cell","send","a"],
           ["cell","gc"], ["cell","gc","--force"], ["deploy"],
           ["deploy","prune"], ["deploy","prune","x"],
           ["deploy","prune","1.5"], ["deploy","prune","1x"],
           ["queue","ack","q","x","tok"], ["queue","ack","q",""],
           ["queue","bogus","q"], ["sql","bogus","db"],
           ["object","bogus","b"], ["backup"], ["backup","restore"],
           ["backup","restore","f"],
           ["version","extra"], ["help","extra"], ["--version"],
           ["KV","get","ns","k"], ["cell","list","extra"]],
    [?assertEqual({error, {usage, Args}}, nestd_cli:parse(Args))
     || Args <- Bad, Args =/= ["deploy","prune","x"],
        Args =/= ["deploy","prune","1.5"],
        Args =/= ["deploy","prune","1x"],
        Args =/= ["queue","ack","q","x","tok"],
        Args =/= ["queue","ack","q",""]],
    %% Bad-integer forms are usage errors too (shape may narrow Args).
    [?assertMatch({error, {usage, _}}, nestd_cli:parse(Args))
     || Args <- [["deploy","prune","x"], ["deploy","prune","1.5"],
                 ["deploy","prune","1x"], ["queue","ack","q","x","tok"],
                 ["queue","ack","q",""]]],
    %% dispatch/1 on raw argv: usage propagates, never crashes.
    ?assertMatch({error, {usage, _}}, nestd_cli:dispatch(["bogus"])),
    ?assertMatch({error, {usage, _}}, nestd_cli:dispatch([])),
    %% Non-dispatchable (daemon/standalone-only) commands are typed.
    [?assertEqual({error, {not_dispatchable, C}}, nestd_cli:dispatch(C))
     || C <- [dev, diagnose, alarms, {cell_send,"a","b","m"}, cell_list,
              {cell_inspect,"a","b"}, {logs,"a","b"}, bogus_atom]],
    ok.

cli_help_version() ->
    {ok, Help} = nestd_cli:dispatch(help),
    ?assertEqual(Help, nestd_cli:help()),
    [?assert(contains(Help, W)) || W <- ["dev","diagnose","alarms",
        "cell send","cell list","cell inspect","logs","deploy",
        "rollback","prune","cell delete","cell gc","version",
        "kv get","kv put","queue push","queue ack","delivery_token",
        "queue dlq","sql tables","sql insert","object put",
        "object head","backup","restore"]],
    {ok, Help2} = nestd_cli:dispatch(["--help"]),
    ?assertEqual(Help, Help2),
    ?assertEqual({ok, "nestd 1.3.1"}, nestd_cli:dispatch(version)),
    ?assertEqual({ok, "nestd 1.3.1"}, nestd_cli:dispatch(["version"])),
    ok.

cli_kv() ->
    D = fun nestd_cli:dispatch/1,
    ?assertEqual({error, not_found}, D(["kv","get","sepd","missing"])),
    ?assertEqual({ok, ok}, D(["kv","put","sepd","k1","v1"])),
    ?assertEqual({ok, <<"v1">>}, D(["kv","get","sepd","k1"])),
    ?assertEqual({ok, ok}, D(["kv","put","sepd","k1","v2"])),
    ?assertEqual({ok, <<"v2">>}, D(["kv","get","sepd","k1"])),
    %% Many keys, namespace isolation, list.
    [?assertEqual({ok, ok},
                  D(["kv","put","sepd","key-" ++ integer_to_list(I),
                     "val-" ++ integer_to_list(I)]))
     || I <- lists:seq(1, 60)],
    [?assertEqual({ok, ok},
                  D(["kv","put","other","key-" ++ integer_to_list(I),
                     "other"])) || I <- lists:seq(1, 5)],
    {ok, {Keys, _Next}} = D(["kv","list","sepd"]),
    ?assertEqual(61, length(Keys)),
    ?assert(lists:member("k1", Keys)),
    ?assert(lists:member("key-60", Keys)),
    {ok, {OtherKeys, _}} = D(["kv","list","other"]),
    ?assertEqual(5, length(OtherKeys)),
    ?assertEqual({ok, <<"val-42">>}, D(["kv","get","sepd","key-42"])),
    ?assertEqual({ok, <<"other">>}, D(["kv","get","other","key-3"])),
    ?assertEqual({error, not_found}, D(["kv","get","other","key-42"])),
    %% Unicode / spaces / empty value roundtrip.
    %% argv arrives as UTF-8 bytes in a byte list.
    ?assertEqual({ok, ok}, D(["kv","put","sepd","uni",
                              binary_to_list(<<"héllo wörld"/utf8>>)])),
    ?assertEqual({ok, <<"héllo wörld"/utf8>>},
                 D(["kv","get","sepd","uni"])),
    ?assertEqual({ok, ok}, D(["kv","put","sepd","empty",""])),
    ?assertEqual({ok, <<>>}, D(["kv","get","sepd","empty"])),
    %% Delete: gone, re-delete ok, other ns untouched.
    ?assertEqual({ok, ok}, D(["kv","delete","sepd","k1"])),
    ?assertEqual({error, not_found}, D(["kv","get","sepd","k1"])),
    ?assertEqual({ok, ok}, D(["kv","delete","sepd","k1"])),
    {ok, {Keys2, _}} = D(["kv","list","sepd"]),
    ?assertEqual(62, length(Keys2)),
    {ok, {EmptyNs, _}} = D(["kv","list","never-used-ns"]),
    ?assertEqual([], EmptyNs),
    ok.

cli_queue() ->
    D = fun nestd_cli:dispatch/1,
    ?assertEqual({ok, empty}, D(["queue","pull","sepd-q"])),
    ?assertEqual({ok, []}, D(["queue","dlq","sepd-q"])),
    {ok, Id1} = D(["queue","push","sepd-q","first"]),
    {ok, Id2} = D(["queue","push","sepd-q","second"]),
    ?assert(is_integer(Id1) andalso Id2 > Id1),
    {ok, {Id1, <<"first">>, Tok1}} = D(["queue","pull","sepd-q"]),
    ?assert(is_binary(Tok1) andalso byte_size(Tok1) > 0),
    %% Tokenless + wrong-token ack/nack are typed, message survives.
    ?assertEqual({error, delivery_token_required},
                 D(["queue","ack","sepd-q",integer_to_list(Id1)])),
    ?assertEqual({error, delivery_token_required},
                 D(["queue","nack","sepd-q",integer_to_list(Id1)])),
    ?assertMatch({error, _},
                 D(["queue","ack","sepd-q",integer_to_list(Id1),"bad"])),
    ?assertMatch({error, _},
                 D(["queue","ack","sepd-q","999999",
                    binary_to_list(Tok1)])),
    ?assertEqual({ok, ok},
                 D(["queue","ack","sepd-q",integer_to_list(Id1),
                    binary_to_list(Tok1)])),
    %% Stale token reuse after ack fails.
    ?assertMatch({error, _},
                 D(["queue","ack","sepd-q",integer_to_list(Id1),
                    binary_to_list(Tok1)])),
    %% Nack redelivers with a fresh token; 3rd nack -> DLQ.
    {ok, {Id2, <<"second">>, T2a}} = D(["queue","pull","sepd-q"]),
    ?assertEqual({ok, ok}, D(["queue","nack","sepd-q",
                              integer_to_list(Id2),binary_to_list(T2a)])),
    {ok, {Id2, <<"second">>, T2b}} = D(["queue","pull","sepd-q"]),
    ?assert(T2b =/= T2a),
    ?assertEqual({ok, ok}, D(["queue","nack","sepd-q",
                              integer_to_list(Id2),binary_to_list(T2b)])),
    {ok, {Id2, <<"second">>, T2c}} = D(["queue","pull","sepd-q"]),
    ?assertEqual({ok, ok}, D(["queue","nack","sepd-q",
                              integer_to_list(Id2),binary_to_list(T2c)])),
    ?assertEqual({ok, [{Id2, <<"second">>}]}, D(["queue","dlq","sepd-q"])),
    ?assertEqual({ok, empty}, D(["queue","pull","sepd-q"])),
    %% Bulk: 100 pushes pull+ack in FIFO order, queue isolation.
    Ids = [begin {ok, I} = D(["queue","push","sepd-bulk",
                              "m" ++ integer_to_list(N)]), I end
           || N <- lists:seq(1, 100)],
    ?assertEqual(lists:sort(Ids), Ids),
    [begin {ok, {I, Body, Tok}} = D(["queue","pull","sepd-bulk"]),
           ?assertEqual(list_to_binary("m" ++ integer_to_list(N)), Body),
           ?assertEqual({ok, ok},
                        D(["queue","ack","sepd-bulk",
                           integer_to_list(I),binary_to_list(Tok)]))
     end || N <- lists:seq(1, 100)],
    ?assertEqual({ok, empty}, D(["queue","pull","sepd-bulk"])),
    ?assertEqual({ok, empty}, D(["queue","pull","sepd-other-q"])),
    ok.

cli_sql() ->
    D = fun nestd_cli:dispatch/1,
    ?assertEqual({ok, []}, D(["sql","tables","sepd-db"])),
    ?assertEqual({ok, ok}, D(["sql","create-table","sepd-db","users"])),
    ?assertMatch({error, _}, D(["sql","create-table","sepd-db","users"])),
    {ok, Tables} = D(["sql","tables","sepd-db"]),
    ?assert(lists:member("users", Tables)),
    ?assertEqual({ok, []}, D(["sql","select","sepd-db","users"])),
    [begin Json = "{\"id\":" ++ integer_to_list(I) ++
                  ",\"name\":\"u" ++ integer_to_list(I) ++ "\"}",
           ?assertMatch({ok, _}, D(["sql","insert","sepd-db","users",Json]))
     end || I <- lists:seq(1, 30)],
    {ok, Rows} = D(["sql","select","sepd-db","users"]),
    ?assertEqual(30, length(Rows)),
    ?assert(lists:any(fun(R) -> maps:get(<<"name">>, R, none) =:= <<"u17">>
                      end, Rows)),
    %% Bad JSON / non-object JSON / missing table are typed.
    ?assertEqual({error, bad_json},
                 D(["sql","insert","sepd-db","users","{oops"])),
    ?assertEqual({error, bad_json},
                 D(["sql","insert","sepd-db","users","[1,2]"])),
    ?assertEqual({error, bad_json},
                 D(["sql","insert","sepd-db","users","\"str\""])),
    ?assertMatch({error, _}, D(["sql","select","sepd-db","ghost"])),
    ?assertMatch({error, _},
                 D(["sql","insert","sepd-db","ghost","{\"a\":1}"])),
    %% Second db/table isolation.
    ?assertEqual({ok, ok}, D(["sql","create-table","sepd-db2","users"])),
    ?assertEqual({ok, []}, D(["sql","select","sepd-db2","users"])),
    {ok, RowsAgain} = D(["sql","select","sepd-db","users"]),
    ?assertEqual(30, length(RowsAgain)),
    ok.

cli_object() ->
    D = fun nestd_cli:dispatch/1,
    ?assertEqual({error, not_found}, D(["object","get","bkt","nope"])),
    ?assertEqual({error, not_found}, D(["object","head","bkt","nope"])),
    ?assertEqual({ok, []}, D(["object","list","bkt"])),
    ?assertEqual({ok, ok}, D(["object","put","bkt","a.txt","hello"])),
    ?assertEqual({ok, <<"hello">>}, D(["object","get","bkt","a.txt"])),
    {ok, Meta} = D(["object","head","bkt","a.txt"]),
    ?assertEqual(5, maps:get(size, Meta)),
    ?assert(is_binary(maps:get(sha256, Meta))),
    ?assert(is_binary(maps:get(etag, Meta))),
    %% Nested keys + many objects + bucket isolation.
    [?assertEqual({ok, ok},
                  D(["object","put","bkt",
                     "dir/sub/obj-" ++ integer_to_list(I) ++ ".bin",
                     "payload-" ++ integer_to_list(I)]))
     || I <- lists:seq(1, 40)],
    [?assertEqual({ok, ok},
                  D(["object","put","bkt2","obj-" ++ integer_to_list(I),
                     "x"])) || I <- lists:seq(1, 3)],
    {ok, Listed} = D(["object","list","bkt"]),
    ?assertEqual(41, length(Listed)),
    ?assert(lists:member("a.txt", Listed)),
    ?assert(lists:member("dir/sub/obj-40.bin", Listed)),
    {ok, Listed2} = D(["object","list","bkt2"]),
    ?assertEqual(3, length(Listed2)),
    %% Overwrite changes size/etag.
    ?assertEqual({ok, ok}, D(["object","put","bkt","a.txt","hello world!"])),
    {ok, Meta2} = D(["object","head","bkt","a.txt"]),
    ?assertEqual(12, maps:get(size, Meta2)),
    ?assert(maps:get(etag, Meta2) =/= maps:get(etag, Meta)),
    %% Delete.
    ?assertEqual({ok, ok}, D(["object","delete","bkt","a.txt"])),
    ?assertEqual({error, not_found}, D(["object","get","bkt","a.txt"])),
    ?assertEqual({error, not_found}, D(["object","head","bkt","a.txt"])),
    {ok, Listed3} = D(["object","list","bkt"]),
    ?assertEqual(40, length(Listed3)),
    ok.

cli_deploy() ->
    D = fun nestd_cli:dispatch/1,
    Dir = get(sepd_dir),
    App = Dir ++ "-app",
    write_file(filename:join(App, "nestd.yml"), <<"name: sepd\n">>),
    write_file(filename:join(App, "index.html"), <<"<h1>v1</h1>">>),
    write_file(filename:join([App, "sub", "app.js"]), <<"v1();">>),
    ?assertEqual({ok, none}, D(["deploy","current"])),
    ?assertEqual({ok, []}, D(["deploy","list"])),
    ?assertMatch({error, _}, D(["deploy","rollback"])),
    ?assertMatch({error, _}, D(["deploy","/tmp/no-such-sepd-dir-xyz"])),
    Empty = Dir ++ "-emptyapp",
    ok = filelib:ensure_dir(filename:join(Empty, "x")),
    ?assertMatch({error, _}, D(["deploy",Empty])),
    ?assertEqual({ok, none}, D(["deploy","current"])),
    ?assertEqual({ok, 1}, D(["deploy",App])),
    {ok, Cur1} = D(["deploy","current"]),
    ?assertEqual(1, maps:get(generation, Cur1)),
    ?assertEqual({ok, [1]}, D(["deploy","list"])),
    [begin write_file(filename:join(App, "index.html"),
                      list_to_binary("<h1>v" ++ integer_to_list(G) ++
                                     "</h1>")),
           ?assertEqual({ok, G}, D(["deploy",App]))
     end || G <- lists:seq(2, 6)],
    ?assertEqual({ok, [1,2,3,4,5,6]}, D(["deploy","list"])),
    {ok, Cur6} = D(["deploy","current"]),
    ?assertEqual(6, maps:get(generation, Cur6)),
    ?assertEqual(5, maps:get(previous, Cur6)),
    %% Rollback flips to previous; second rollback flips back.
    ?assertEqual({ok, 5}, D(["deploy","rollback"])),
    {ok, Cur5} = D(["deploy","current"]),
    ?assertEqual(5, maps:get(generation, Cur5)),
    ?assertEqual({ok, 6}, D(["deploy","rollback"])),
    %% Prune keeps newest N, never current/previous.
    {ok, Deleted} = D(["deploy","prune","2"]),
    ?assert(lists:all(fun(G) -> G =< 4 end, Deleted)),
    {ok, Gens} = D(["deploy","list"]),
    ?assert(lists:member(6, Gens) andalso lists:member(5, Gens)),
    ?assertEqual({ok, []}, D(["deploy","prune","100"])),
    %% Negative keep: typed error, never a crash (src bug fix).
    ?assertMatch({error, _}, D(["deploy","prune","-1"])),
    ?assertMatch({error, _}, nestd_deploy:prune(-5)),
    ?assertMatch({error, _}, nestd_deploy:prune(not_a_number)),
    _ = file:del_dir_r(App), _ = file:del_dir_r(Empty),
    ok.

cli_cell_backup() ->
    D = fun nestd_cli:dispatch/1,
    {ok, S1} = nestd_router:send("agent", "sepd-cell", <<"hi">>),
    ?assertEqual(1, maps:get(count, S1)),
    ?assertMatch({ok, _}, D(["cell","gc","--dry-run"])),
    {ok, Deleted} = D(["cell","delete","agent","sepd-cell"]),
    ?assert(is_integer(Deleted) andalso Deleted >= 1),
    ?assert(not lists:member({"agent","sepd-cell"},
                             nestd_router:list_resident())),
    %% Deleting again is a clean no-op count.
    ?assertMatch({ok, _}, D(["cell","delete","agent","sepd-cell"])),
    %% Backup + restore drill through dispatch.
    {ok, _} = nestd_router:send("agent", "sepd-keep", <<"keepme">>),
    ?assertEqual({ok, ok}, D(["kv","put","sepd","bk","bkval"])),
    Snap = filename:join(get(sepd_dir), "sepd-backup.snap"),
    {ok, BInfo} = D(["backup",Snap]),
    ?assert(maps:get(files, BInfo) > 0),
    ?assert(filelib:is_regular(Snap)),
    RestoreDir = get(sepd_dir) ++ "-restored",
    {ok, RInfo} = D(["backup","restore",Snap,RestoreDir]),
    ?assert(maps:get(files, RInfo) > 0),
    ?assert(filelib:is_regular(
              filename:join([RestoreDir, "kv", "sepd", "bk"]))),
    %% Restore over non-empty dir / missing file: typed errors.
    ?assertMatch({error, _}, D(["backup","restore",Snap,RestoreDir])),
    ?assertMatch({error, _},
                 D(["backup","restore","/tmp/no-sepd.snap",
                    get(sepd_dir) ++ "-restored2"])),
    _ = file:del_dir_r(RestoreDir),
    ok.

cli_operator() ->
    Op = fun nestd_cli:operator_dispatch/1,
    ?assertEqual({ok, <<"nestd 1.3.1">>}, Op(["version"])),
    {ok, Help} = Op(["help"]),
    ?assert(contains(Help, "usage: nestd")),
    {ok, Diag} = Op(["diagnose"]),
    [?assert(contains(Diag, W)) || W <- ["nestd 1.3.1","(daemon)",
        "local CAS probe","conflict","docker socket","features:",
        "sqlite3 binary","fleet lease","deploy generation",
        "resident cells","secrets:"]],
    {ok, Alarms} = Op(["alarms"]),
    ?assert(is_binary(Alarms)),
    %% Cell send/inspect/list/logs via daemon operator.
    {ok, SendOut} = Op(["cell","send","agent","op-cell","hello-op"]),
    SendJson = nestd_json:decode(SendOut),
    ?assertEqual(true, maps:get(<<"ok">>, SendJson)),
    ?assertEqual(1, maps:get(<<"count">>, SendJson)),
    {ok, SendOut2} = Op(["cell","send","agent","op-cell","again"]),
    ?assertEqual(2, maps:get(<<"count">>, nestd_json:decode(SendOut2))),
    {ok, Inspect} = Op(["cell","inspect","agent","op-cell"]),
    IJson = nestd_json:decode(Inspect),
    ?assertEqual(2, maps:get(<<"count">>, IJson)),
    ?assertEqual([<<"hello-op">>, <<"again">>],
                 maps:get(<<"messages">>, IJson)),
    {ok, ListOut} = Op(["cell","list"]),
    LJson = nestd_json:decode(ListOut),
    ?assertEqual(<<"ok">>, maps:get(<<"status">>, LJson)),
    ?assertEqual(<<"1.3.1">>, maps:get(<<"version">>, LJson)),
    ?assert(lists:member([<<"agent">>, <<"op-cell">>],
                         maps:get(<<"resident">>, LJson))),
    {ok, Logs} = Op(["logs","agent","op-cell"]),
    ?assert(is_binary(Logs)),
    %% Every dispatch group also works via operator (binary output).
    ?assertMatch({ok, _}, Op(["kv","put","opns","k","opval"])),
    ?assertEqual({ok, <<"opval">>}, Op(["kv","get","opns","k"])),
    ?assertMatch({error, _}, Op(["kv","get","opns","missing"])),
    ?assertMatch({ok, _}, Op(["kv","list","opns"])),
    ?assertMatch({ok, _}, Op(["kv","delete","opns","k"])),
    {ok, PushOut} = Op(["queue","push","op-q","opmsg"]),
    ?assert(is_binary(PushOut)),
    {ok, PullOut} = Op(["queue","pull","op-q"]),
    ?assert(contains(PullOut, "opmsg")),
    ?assertMatch({ok, _}, Op(["queue","dlq","op-q"])),
    ?assertMatch({error, _}, Op(["queue","ack","op-q","1"])),
    ?assertMatch({ok, _}, Op(["sql","create-table","op-db","t"])),
    ?assertMatch({ok, _}, Op(["sql","insert","op-db","t","{\"a\":1}"])),
    {ok, SelOut} = Op(["sql","select","op-db","t"]),
    ?assert(contains(SelOut, "a")),
    ?assertMatch({ok, _}, Op(["sql","tables","op-db"])),
    ?assertMatch({error, _}, Op(["sql","insert","op-db","t","{bad"])),
    ?assertMatch({ok, _}, Op(["object","put","opb","k","objval"])),
    ?assertEqual({ok, <<"objval">>}, Op(["object","get","opb","k"])),
    ?assertMatch({ok, _}, Op(["object","head","opb","k"])),
    ?assertMatch({ok, _}, Op(["object","list","opb"])),
    ?assertMatch({ok, _}, Op(["object","delete","opb","k"])),
    ?assertMatch({ok, _}, Op(["deploy","current"])),
    ?assertMatch({ok, _}, Op(["deploy","list"])),
    ?assertMatch({ok, _}, Op(["cell","gc","--dry-run"])),
    %% Unknown / malformed: usage error binary, no crash.
    ?assertEqual({error, <<"usage">>}, Op(["bogus"])),
    ?assertEqual({error, <<"usage">>}, Op([])),
    ?assertEqual({error, <<"usage">>}, Op(["kv","get"])),
    ?assertMatch({error, _}, Op(["cell","inspect","agent"])),
    %% Path restriction: fallback mode (no data token) confines
    %% backup/restore/deploy paths to the store dir for non-admin;
    %% admin bypasses; with a data token, operator is unrestricted.
    Inside = filename:join(get(sepd_dir), "op-inside.snap"),
    ?assertMatch({ok, _}, Op(["backup",Inside])),
    os:unsetenv("NESTD_DATA_TOKEN"),
    application:unset_env(nestd, data_token),
    {error, PathErr} = Op(["backup","/tmp/sepd-outside.snap"]),
    ?assert(contains(PathErr, "path_outside_store_dir")),
    {error, PathErr2} = nestd_cli:operator_dispatch(
                          ["deploy","/tmp/sepd-app"], operator),
    ?assert(contains(PathErr2, "path_outside_store_dir")),
    {error, PathErr3} = nestd_cli:operator_dispatch(
                          ["backup","restore",Inside,"/tmp/sepd-out"],
                          operator),
    ?assert(contains(PathErr3, "path_outside_store_dir")),
    %% Inside-store backup still allowed in fallback mode.
    ?assertMatch({ok, _}, Op(["backup",Inside])),
    %% Admin role bypasses the restriction.
    ?assertMatch({ok, _}, nestd_cli:operator_dispatch(
                            ["backup","/tmp/sepd-admin.snap"], admin)),
    _ = file:delete("/tmp/sepd-admin.snap"),
    os:putenv("NESTD_DATA_TOKEN", "sepd-data-token-0123456789abcdef"),
    ?assertMatch({ok, _}, Op(["backup","/tmp/sepd-outside.snap"])),
    _ = file:delete("/tmp/sepd-outside.snap"),
    ok.

cli_fast_scripts() ->
    Root = repo_root(),
    Files = ["scripts/nestd-fast.sh", "scripts/nestd-fast.py",
             "scripts/nestd.sh", "bin/nestd", "bin/nestd.src"],
    [begin P = filename:join(Root, F),
           ?assert(filelib:is_regular(P)),
           {ok, Info} = file:read_file_info(P),
           ?assert(element(2, Info) > 0)
     end || F <- Files],
    {ok, FastSh} = file:read_file(filename:join(Root,"scripts/nestd-fast.sh")),
    ?assert(contains(FastSh, "nestd-fast.py")),
    {ok, NestdSh} = file:read_file(filename:join(Root,"scripts/nestd.sh")),
    ?assert(contains(NestdSh, "nestd-fast.sh")),
    {ok, FastPy} = file:read_file(filename:join(Root,"scripts/nestd-fast.py")),
    [?assert(contains(FastPy, W)) || W <- ["#!/usr/bin/env python3",
        "/operator/cli", "NESTD_DAEMON", "operator.secret",
        "x-nestd-signature"]],
    %% Executable bits on the entry scripts.
    [begin {ok, Info} = file:read_file_info(filename:join(Root, F)),
           ?assert(element(8, Info) band 8#111 =/= 0)
     end || F <- ["scripts/nestd-fast.sh","scripts/nestd-fast.py",
                  "scripts/nestd.sh","bin/nestd"]],
    case os:find_executable("python3") of
        false -> io:format("sepd cli: python3 absent, "
                           "subprocess checks skipped~n");
        _ -> cli_fast_subprocess()
    end,
    ok.

cli_fast_subprocess() ->
    Port = integer_to_list(get(sepd_http)),
    DaemonEnv = [{"NESTD_HTTP_PORT", Port},
                 {"NESTD_OPERATOR_SECRET",
                  "sepd-operator-secret-0123456789"},
                 {"NESTD_STORE_DIR", get(sepd_dir)}],
    %% Daemon mode: this VM is the daemon; fast client POSTs to it.
    {0, VOut} = sh("python3 scripts/nestd-fast.py version", DaemonEnv),
    ?assert(contains(VOut, "nestd 1.3.1")),
    {0, VOut2} = sh("bash scripts/nestd.sh version", DaemonEnv),
    ?assert(contains(VOut2, "nestd 1.3.1")),
    {0, _} = sh("bash scripts/nestd-fast.sh kv put fastns fk fval",
                DaemonEnv),
    {0, KvOut} = sh("python3 scripts/nestd-fast.py kv get fastns fk",
                    DaemonEnv),
    ?assert(contains(KvOut, "fval")),
    {0, CellOut} = sh("python3 scripts/nestd-fast.py "
                      "cell send agent fast-cell via-fast", DaemonEnv),
    ?assert(contains(CellOut, "count")),
    %% Unknown command via daemon: hard error, exit 1, no fallback rerun.
    {1, BogusOut} = sh("python3 scripts/nestd-fast.py boguscmd",
                       DaemonEnv),
    ?assert(contains(BogusOut, "error")),
    case os:find_executable("escript") of
        false ->
            io:format("sepd cli: escript absent, fallback "
                      "subprocess checks skipped~n");
        _ ->
            %% help/version go straight to the escript.
            {0, HelpOut} = sh("python3 scripts/nestd-fast.py help",
                              DaemonEnv),
            ?assert(contains(HelpOut, "usage: nestd")),
            {0, BinV} = sh("./bin/nestd version", []),
            ?assert(contains(BinV, "nestd 1.3.1")),
            %% NESTD_DAEMON=0 forces escript path.
            {0, Forced} = sh("python3 scripts/nestd-fast.py version",
                             [{"NESTD_DAEMON","0"} | DaemonEnv]),
            ?assert(contains(Forced, "nestd 1.3.1")),
            %% Connect-refused (no daemon on that port) falls back to
            %% standalone escript: kv put+get in a scratch store.
            Standalone = get(sepd_dir) ++ "-standalone",
            ok = filelib:ensure_dir(filename:join(Standalone, "x")),
            SEnv = [{"NESTD_HTTP_PORT","19499"},
                    {"NESTD_WS_PORT","19500"},
                    {"NESTD_STORE_DIR", Standalone},
                    {"NESTD_OPERATOR_SECRET",
                     "sepd-operator-secret-0123456789"},
                    {"NESTD_DATA_TOKEN",
                     "sepd-data-token-0123456789abcdef"}],
            {0, _} = sh("python3 scripts/nestd-fast.py "
                        "kv put solo sk sval", SEnv),
            {0, SoloOut} = sh("python3 scripts/nestd-fast.py "
                              "kv get solo sk", SEnv),
            ?assert(contains(SoloOut, "sval")),
            _ = file:del_dir_r(Standalone)
    end,
    ok.

%% ================= assets + multiapp =================
run_assets_multiapp() ->
    suite(assets_multiapp, "assets", 19411,
          fun assets_multiapp_all/0).

assets_multiapp_all() ->
    assets_many(), assets_traversal(), multiapp_100(),
    multiapp_isolation_extra(), ok.

assets_many() ->
    Root = get(sepd_assets),
    ?assertEqual(Root, nestd_assets:root()),
    Exts = [{".html",<<"text/html">>}, {".css",<<"text/css">>},
            {".js",<<"text/javascript">>},
            {".json",<<"application/json">>},
            {".png",<<"image/png">>}, {".jpg",<<"image/jpeg">>},
            {".svg",<<"image/svg+xml">>}, {".txt",<<"text/plain">>},
            {".wasm",<<"application/wasm">>},
            {".bin",<<"application/octet-stream">>},
            {".gz",<<"application/octet-stream">>},
            {"",<<"application/octet-stream">>}],
    %% content_type/1 direct for every known + unknown extension.
    [?assertEqual(CT, nestd_assets:content_type("x/y/file" ++ Ext))
     || {Ext, CT} <- Exts],
    ?assertEqual(<<"application/octet-stream">>,
                 nestd_assets:content_type("archive.tar.gz")),
    ?assertEqual(<<"text/plain">>,
                 nestd_assets:content_type("a.b.c.txt")),
    %% 60 files across nested dirs, exact bytes + type served.
    Files = [{lists:flatten(io_lib:format("dir~p/sub/file-~p~s",
                                          [I rem 5, I, Ext])),
              CT, list_to_binary("content-" ++ integer_to_list(I))}
             || {I, {Ext, CT}} <-
                    lists:zip(lists:seq(1, 60),
                              lists:flatten(
                                lists:duplicate(5, Exts)))],
    [begin write_file(filename:join(Root, Rel), Bin),
           ?assertEqual({ok, CT, Bin}, nestd_assets:serve(Rel)),
           ?assertEqual({ok, CT, Bin},
                        nestd_assets:serve(list_to_binary(Rel))),
           ?assertEqual({ok, CT, Bin},
                        nestd_assets:serve("/" ++ Rel)),
           ?assertEqual({ok, CT, Bin},
                        nestd_assets:serve("//" ++ Rel))
     end || {Rel, CT, Bin} <- Files],
    %% Empty, large, binary-all-bytes, dotted/space/unicode names.
    write_file(filename:join(Root, "empty.txt"), <<>>),
    ?assertEqual({ok, <<"text/plain">>, <<>>},
                 nestd_assets:serve("empty.txt")),
    Big = binary:copy(<<"0123456789abcdef">>, 131072), %% 2 MiB
    write_file(filename:join(Root, "big.bin"), Big),
    ?assertEqual({ok, <<"application/octet-stream">>, Big},
                 nestd_assets:serve("big.bin")),
    AllBytes = << <<B>> || B <- lists:seq(0, 255) >>,
    write_file(filename:join(Root, "all.png"), AllBytes),
    ?assertEqual({ok, <<"image/png">>, AllBytes},
                 nestd_assets:serve("all.png")),
    write_file(filename:join(Root, "a.b.c.txt"), <<"dotted">>),
    ?assertMatch({ok, _, <<"dotted">>}, nestd_assets:serve("a.b.c.txt")),
    write_file(filename:join(Root, "with space.txt"), <<"sp">>),
    ?assertMatch({ok, _, <<"sp">>}, nestd_assets:serve("with space.txt")),
    Uni = "héllo.txt",
    write_file(filename:join(Root, Uni), <<"uni">>),
    ?assertMatch({ok, _, <<"uni">>}, nestd_assets:serve(Uni)),
    %% Deep nesting.
    Deep = "a/b/c/d/e/f/g/deep.json",
    write_file(filename:join(Root, Deep), <<"{\"deep\":true}">>),
    ?assertEqual({ok, <<"application/json">>, <<"{\"deep\":true}">>},
                 nestd_assets:serve(Deep)),
    %% Missing / directory / empty path: not_found, never crash.
    [?assertEqual({error, not_found}, nestd_assets:serve(P))
     || P <- ["nope.txt", "dir0/nope.txt", "dir0", "dir0/sub", "",
              "/", "a/b/c", "empty.txt/child"]],
    ok.

assets_traversal() ->
    Root = get(sepd_assets),
    write_file(filename:join(Root, "ok.txt"), <<"ok">>),
    write_file(filename:join([Root, "sub", "inner.txt"]), <<"inner">>),
    write_file(filename:join(Root, ".hidden"), <<"secret">>),
    write_file(filename:join([Root, "sub", ".hidden2"]), <<"secret2">>),
    Outside = get(sepd_dir) ++ "-outside.txt",
    ok = file:write_file(Outside, <<"outside-secret">>),
    _ = file:make_symlink(Outside, filename:join(Root, "link.txt")),
    _ = file:make_symlink(filename:join(Root, "ok.txt"),
                          filename:join(Root, "link-inside.txt")),
    _ = file:make_symlink(filename:dirname(Root),
                          filename:join(Root, "linkdir")),
    Trav = ["../secret", "..", ".", "./ok.txt", "sub/../ok.txt",
            "sub/../../etc/passwd", "a/../../b", ".hidden",
            "sub/.hidden2", ".git/config", "sub/./inner.txt",
            "..\\secret", "sub\\inner.txt", "a\\b.txt",
            "link.txt", "link-inside.txt", "linkdir/ok.txt",
            "....//secret", "..;/secret"],
    %% "..;/secret" and "...." are dot-prefixed components: refused.
    [?assertEqual({error, traversal}, nestd_assets:serve(P))
     || P <- Trav],
    %% Absolute-looking paths are rooted under assets (not_found,
    %% and crucially never the real /etc/passwd).
    ?assertEqual({error, not_found}, nestd_assets:serve("/etc/passwd")),
    ?assertEqual({error, not_found},
                 nestd_assets:serve("//etc/passwd")),
    %% Percent-escapes are not decoded at this layer: plain miss.
    ?assertEqual({error, not_found},
                 nestd_assets:serve("%2e%2e/secret")),
    ?assertEqual({error, not_found},
                 nestd_assets:serve("sub/%2e%2e/ok.txt")),
    %% Legit paths still serve after all that.
    ?assertEqual({ok, <<"text/plain">>, <<"ok">>},
                 nestd_assets:serve("ok.txt")),
    ?assertEqual({ok, <<"text/plain">>, <<"inner">>},
                 nestd_assets:serve("sub/inner.txt")),
    _ = file:delete(Outside),
    ok.

app_name(I) -> lists:flatten(io_lib:format("app-~3..0w", [I])).

multiapp_100() ->
    %% 100 apps, same class+id, 3 messages each, all in parallel.
    Results = parallel(100, fun(I) ->
        App = app_name(I),
        [begin {ok, S} = nestd_multiapp:send(
                           App, "agent", "same",
                           list_to_binary(App ++ "-m" ++
                                          integer_to_list(J))),
               maps:get(count, S) end || J <- lists:seq(1, 3)]
    end),
    [?assertEqual([1,2,3], R) || R <- Results],
    %% Every app's state contains only its own messages, in order.
    [begin {ok, S} = nestd_multiapp:get_state(App, "agent", "same"),
           ?assertEqual(3, maps:get(count, S)),
           ?assertEqual([list_to_binary(App ++ "-m" ++
                                        integer_to_list(J))
                         || J <- lists:seq(1, 3)],
                        maps:get(messages, S))
     end || App <- [app_name(I) || I <- lists:seq(1, 100)]],
    %% list_apps sees exactly the 100 apps; key_prefix shape.
    ?assertEqual(lists:sort([app_name(I) || I <- lists:seq(1, 100)]),
                 lists:sort(nestd_multiapp:list_apps())),
    ?assertEqual("apps/app-001", nestd_multiapp:key_prefix("app-001")),
    %% Store keys are namespaced per app.
    Keys = nestd_store:list("apps"),
    ?assert(length(Keys) >= 100),
    [?assert(lists:any(fun(K) -> lists:prefix("apps/" ++ App ++ "/", K)
                       end, Keys))
     || App <- [app_name(1), app_name(50), app_name(100)]],
    %% Even apps get a 4th message; odd apps unchanged.
    [begin {ok, S} = nestd_multiapp:send(app_name(I), "agent", "same",
                                         <<"extra">>),
           ?assertEqual(4, maps:get(count, S))
     end || I <- lists:seq(2, 100, 2)],
    [begin {ok, S} = nestd_multiapp:get_state(app_name(I),
                                              "agent", "same"),
           ?assertEqual(3, maps:get(count, S))
     end || I <- lists:seq(1, 99, 2)],
    ok.

multiapp_isolation_extra() ->
    %% Same app, different class/id: independent cells.
    {ok, A} = nestd_multiapp:send("iso", "agent", "one", <<"a1">>),
    {ok, B} = nestd_multiapp:send("iso", "agent", "two", <<"b1">>),
    {ok, C} = nestd_multiapp:send("iso", "other", "one", <<"c1">>),
    {ok, D} = nestd_router:send("agent", "one", <<"default-app">>),
    [?assertEqual(1, maps:get(count, S)) || S <- [A, B, C, D]],
    {ok, A2} = nestd_multiapp:send("iso", "agent", "one", <<"a2">>),
    ?assertEqual(2, maps:get(count, A2)),
    {ok, BState} = nestd_multiapp:get_state("iso", "agent", "two"),
    ?assertEqual([<<"b1">>], maps:get(messages, BState)),
    {ok, DState} = nestd_router:get_state("agent", "one"),
    ?assertEqual([<<"default-app">>], maps:get(messages, DState)),
    %% Shed one app's cell: state reloads from its own store keys,
    %% neighbours unaffected.
    ?assertMatch({ok, _}, nestd_router:shed("app-007", "agent", "same")),
    timer:sleep(100),
    {ok, S7} = nestd_multiapp:get_state("app-007", "agent", "same"),
    ?assertEqual(3, maps:get(count, S7)),
    ?assertEqual(<<"app-007-m1">>, hd(maps:get(messages, S7))),
    %% Delete one app's cell: only that app loses it.
    {ok, DelN} = nestd_router:delete_cell("app-008", "agent", "same"),
    ?assert(DelN >= 1),
    {ok, S8} = nestd_multiapp:get_state("app-008", "agent", "same"),
    ?assertEqual(0, maps:get(count, S8)),
    {ok, S9} = nestd_multiapp:get_state("app-009", "agent", "same"),
    ?assertEqual(3, maps:get(count, S9)),
    {ok, S10} = nestd_multiapp:get_state("app-010", "agent", "same"),
    ?assertEqual(4, maps:get(count, S10)),
    ok.

%% ================= agent + workers =================
run_agent_workers() ->
    suite(agent_workers, "agent", 19421, fun agent_workers_all/0).

agent_workers_all() ->
    agent_mock_turns(), agent_stream(), agent_sse(),
    worker_pool_stress(), worker_crash_timeout(),
    js_dispatch(), python_dispatch(), wasm_dispatch(), ok.

agent_mock_turns() ->
    Cfg = #{mode => mock, max_turns => 1000},
    %% 50 sequential turns on one cell: transcript grows by 2/turn.
    [begin Prompt = list_to_binary("prompt-" ++ integer_to_list(I)),
           {ok, Reply} = nestd_agent:run_turn(Cfg, "agent",
                                              "sepd-agent", Prompt),
           ?assertEqual(<<"mock-reply: ", Prompt/binary>>, Reply)
     end || I <- lists:seq(1, 50)],
    {ok, S} = nestd_router:get_state("agent", "sepd-agent"),
    ?assertEqual(100, maps:get(count, S)),
    Msgs = maps:get(messages, S),
    ?assertEqual(<<"prompt-1">>, hd(Msgs)),
    ?assertEqual(<<"mock-reply: prompt-50">>, lists:last(Msgs)),
    %% Budget: max_turns counts messages; exact boundary.
    BCfg = #{mode => mock, max_turns => 4},
    {ok, _} = nestd_agent:run_turn(BCfg, "agent", "budget", <<"p1">>),
    {ok, _} = nestd_agent:run_turn(BCfg, "agent", "budget", <<"p2">>),
    ?assertEqual({error, budget_exceeded},
                 nestd_agent:run_turn(BCfg, "agent", "budget", <<"p3">>)),
    {ok, BS} = nestd_router:get_state("agent", "budget"),
    ?assertEqual(4, maps:get(count, BS)),
    %% Zero budget refuses the first turn, records nothing.
    ?assertEqual({error, budget_exceeded},
                 nestd_agent:run_turn(#{mode => mock, max_turns => 0},
                                      "agent", "budget0", <<"p">>)),
    %% 20 cells in parallel, 5 turns each: no cross-talk.
    Results = parallel(20, fun(I) ->
        Id = "par-agent-" ++ integer_to_list(I),
        [{ok, _} = nestd_agent:run_turn(
                     Cfg, "agent", Id,
                     list_to_binary("c" ++ integer_to_list(I) ++
                                    "-" ++ integer_to_list(J)))
         || J <- lists:seq(1, 5)],
        {ok, St} = nestd_router:get_state("agent", Id),
        {maps:get(count, St), hd(maps:get(messages, St))}
    end),
    [?assertEqual({10, list_to_binary("c" ++ integer_to_list(I) ++ "-1")},
                  lists:nth(I, Results)) || I <- lists:seq(1, 20)],
    %% Empty / unicode / large prompts.
    {ok, <<>>} = case nestd_agent:run_turn(Cfg, "agent", "edge",
                                           <<>>) of
                     {ok, R} -> {ok, binary:part(R, 12, 0)} end,
    {ok, Uni} = nestd_agent:run_turn(Cfg, "agent", "edge",
                                     <<"héllo"/utf8>>),
    ?assertEqual(<<"mock-reply: héllo"/utf8>>, Uni),
    BigPrompt = binary:copy(<<"x">>, 100000),
    {ok, BigReply} = nestd_agent:run_turn(Cfg, "agent", "edge",
                                          BigPrompt),
    ?assertEqual(100012, byte_size(BigReply)),
    ok.

collect_stream() ->
    receive {sepd_chunk, C} -> [C | collect_stream()];
            {sepd_done, R} -> [{done, R}];
            {sepd_error, R} -> [{error, R}]
    after 5000 -> error(stream_collect_timeout) end.

agent_stream() ->
    Self = self(),
    Cb = fun({chunk, C}) -> Self ! {sepd_chunk, C};
            ({done, R}) -> Self ! {sepd_done, R};
            ({error, R}) -> Self ! {sepd_error, R} end,
    %% Chunk sizes incl. degenerate 0/negative/non-integer:
    %% must terminate with the full reply (src bug fix), chunks
    %% reassemble exactly, exactly one done, in order.
    [begin Id = "stream-" ++ integer_to_list(N),
           Cfg = #{mode => mock, max_turns => 100, chunk_size => Size},
           Prompt = <<"streaming prompt number ",
                      (integer_to_binary(N))/binary>>,
           {ok, Reply} = nestd_agent:run_turn_stream(
                           Cfg, "agent", Id, Prompt, Cb),
           Events = collect_stream(),
           Chunks = [C || C <- Events, is_binary(C)],
           ?assertEqual([{done, Reply}], [E || E <- Events,
                                               not is_binary(E)]),
           ?assertEqual(Reply, iolist_to_binary(Chunks)),
           ?assertEqual(<<"mock-reply: ", Prompt/binary>>, Reply),
           case Size of
               S when is_integer(S), S > 0 ->
                   ?assert(lists:all(
                             fun(C) -> byte_size(C) =< S end, Chunks));
               _ -> ok
           end,
           {ok, St} = nestd_router:get_state("agent", Id),
           ?assertEqual(2, maps:get(count, St))
     end || {N, Size} <- lists:zip(lists:seq(1, 8),
                                   [1, 3, 8, 1000, 0, -5, <<"x">>,
                                    undefined])],
    %% Budget exceeded in stream mode: error callback, typed return.
    {error, budget_exceeded} =
        nestd_agent:run_turn_stream(#{mode => mock, max_turns => 0},
                                    "agent", "stream-budget",
                                    <<"p">>, Cb),
    %% (with_budget refuses before any callback in current design;
    %%  drain anything that did arrive without asserting on it.)
    receive {sepd_error, _} -> ok after 100 -> ok end,
    receive {sepd_chunk, _} -> error(chunk_on_budget_error)
    after 0 -> ok end,
    ok.

agent_sse() ->
    Ev = fun(C) -> <<"data: {\"choices\":[{\"delta\":{\"content\":\"",
                     C/binary, "\"}}]}\n\n">> end,
    ?assertEqual({[<<"hi">>], <<>>}, nestd_agent:parse_sse(Ev(<<"hi">>))),
    ?assertEqual({[<<"a">>, <<"b">>], <<>>},
                 nestd_agent:parse_sse(<<(Ev(<<"a">>))/binary,
                                         (Ev(<<"b">>))/binary>>)),
    ?assertEqual({[], <<>>},
                 nestd_agent:parse_sse(<<"data: [DONE]\n\n">>)),
    ?assertEqual({[<<"x">>], <<>>},
                 nestd_agent:parse_sse(<<(Ev(<<"x">>))/binary,
                                         "data: [DONE]\n\n">>)),
    %% Incomplete tail is returned as rest, not dropped/mangled.
    Partial = <<"data: {\"choices\":[{\"delta\":{\"content\":\"par">>,
    ?assertEqual({[<<"a">>], Partial},
                 nestd_agent:parse_sse(<<(Ev(<<"a">>))/binary,
                                         Partial/binary>>)),
    ?assertEqual({[], Partial}, nestd_agent:parse_sse(Partial)),
    ?assertEqual({[], <<>>}, nestd_agent:parse_sse(<<>>)),
    %% Empty delta, missing delta, bad JSON, non-data lines: skipped.
    ?assertEqual({[], <<>>}, nestd_agent:parse_sse(Ev(<<>>))),
    ?assertEqual({[], <<>>}, nestd_agent:parse_sse(
                   <<"data: {\"choices\":[{\"delta\":{}}]}\n\n">>)),
    ?assertEqual({[], <<>>},
                 nestd_agent:parse_sse(<<"data: {oops}\n\n">>)),
    ?assertEqual({[], <<>>},
                 nestd_agent:parse_sse(<<": comment\n\n">>)),
    %% CRLF framing (SSE spec) parses the same as LF.
    Crlf = binary:replace(Ev(<<"crlf">>), <<"\n">>, <<"\r\n">>,
                          [global]),
    ?assertEqual({[<<"crlf">>], <<>>}, nestd_agent:parse_sse(Crlf)),
    %% Many events reassemble.
    Many = iolist_to_binary([Ev(integer_to_binary(I))
                             || I <- lists:seq(1, 200)]),
    {Deltas, <<>>} = nestd_agent:parse_sse(Many),
    ?assertEqual(200, length(Deltas)),
    ?assertEqual(<<"1">>, hd(Deltas)),
    ?assertEqual(<<"200">>, lists:last(Deltas)),
    ok.

worker_pool_stress() ->
    %% Invalid configs / unknown pools are typed.
    ?assertEqual({error, invalid_pool_config},
                 nestd_worker:start_pool(sepd_bad, 0, fun(X) -> X end)),
    ?assertEqual({error, invalid_pool_config},
                 nestd_worker:start_pool(sepd_bad, 2, not_a_fun)),
    ?assertEqual({error, {pool_not_started, sepd_ghost}},
                 nestd_worker:dispatch(sepd_ghost, 1)),
    ?assertEqual({error, not_started}, nestd_worker:status(sepd_ghost)),
    ?assertEqual({error, not_started}, nestd_worker:workers(sepd_ghost)),
    ?assertEqual({error, not_started}, nestd_worker:stop_pool(sepd_ghost)),
    %% Stress: 8 workers, 40 callers x 10 dispatches, exact results.
    {ok, _} = nestd_worker:start_pool(sepd_pool, 8,
                                      fun(N) -> {sq, N * N} end),
    ?assertMatch({error, {already_started, _}},
                 nestd_worker:start_pool(sepd_pool, 2,
                                         fun(N) -> N end)),
    Results = parallel(40, fun(I) ->
        [nestd_worker:dispatch(sepd_pool, I * 100 + J)
         || J <- lists:seq(1, 10)] end),
    Flat = lists:append(Results),
    ?assertEqual(400, length(Flat)),
    [?assertEqual({ok, {sq, N * N}}, R)
     || {N, R} <- lists:zip(
                    lists:append([[I * 100 + J || J <- lists:seq(1, 10)]
                                  || I <- lists:seq(1, 40)]), Flat)],
    {ok, Status} = nestd_worker:status(sepd_pool),
    ?assertEqual(8, maps:get(size, Status)),
    ?assertEqual(least_loaded, maps:get(strategy, Status)),
    ?assertEqual(400, maps:get(dispatched, Status)),
    ?assertEqual(0, maps:get(crashed, Status)),
    {ok, Workers} = nestd_worker:workers(sepd_pool),
    ?assertEqual(8, length(Workers)),
    ?assert(lists:all(fun is_process_alive/1, Workers)),
    ok = nestd_worker:stop_pool(sepd_pool),
    ?assertEqual({error, {pool_not_started, sepd_pool}},
                 nestd_worker:dispatch(sepd_pool, 1)),
    %% Round-robin: strict cycle over 3 workers.
    {ok, _} = nestd_worker:start_pool(
                sepd_rr, 3, fun(N) -> {self(), N} end,
                #{strategy => round_robin}),
    RRPids = [begin {ok, {Pid, N}} = nestd_worker:dispatch(sepd_rr, N),
                    Pid end || N <- lists:seq(1, 9)],
    ?assertEqual(3, length(lists:usort(RRPids))),
    ?assertEqual(lists:sublist(RRPids, 3),
                 lists:sublist(RRPids, 4, 3)),
    ?assertEqual(lists:sublist(RRPids, 3),
                 lists:sublist(RRPids, 7, 3)),
    ok = nestd_worker:stop_pool(sepd_rr),
    %% Least-loaded sequential dispatch spreads evenly.
    {ok, _} = nestd_worker:start_pool(
                sepd_ll, 4, fun(N) -> {self(), N} end),
    LLPids = [begin {ok, {Pid, _}} = nestd_worker:dispatch(sepd_ll, N),
                    Pid end || N <- lists:seq(1, 8)],
    Counts = lists:sort([length([1 || P <- LLPids, P =:= W])
                         || W <- lists:usort(LLPids)]),
    ?assertEqual([2,2,2,2], Counts),
    ok = nestd_worker:stop_pool(sepd_ll),
    %% Single-worker pool serialises correctly.
    {ok, _} = nestd_worker:start_pool(sepd_one, 1,
                                      fun(N) -> N + 1 end),
    ?assertEqual([{ok, N + 1} || N <- lists:seq(1, 50)],
                 [nestd_worker:dispatch(sepd_one, N)
                  || N <- lists:seq(1, 50)]),
    ok = nestd_worker:stop_pool(sepd_one),
    ok.

worker_crash_timeout() ->
    Handler = fun(boom) -> error(boom);
                 (slow) -> timer:sleep(400), slow_done;
                 (N) -> N * 3 end,
    {ok, _} = nestd_worker:start_pool(sepd_crash, 4, Handler),
    {ok, Before} = nestd_worker:workers(sepd_crash),
    %% 20 parallel crashes: every caller gets a typed error,
    %% pool replaces every dead worker, good work still flows.
    CrashResults = parallel(20, fun(_) ->
        nestd_worker:dispatch(sepd_crash, boom) end),
    [?assertMatch({error, {worker_crashed, _}}, R)
     || R <- CrashResults],
    %% crashed counts worker deaths (several boom requests may
    %% share one incarnation), not crash dispatches.
    ok = wait_until(fun() ->
        case nestd_worker:status(sepd_crash) of
            {ok, S} -> maps:get(crashed, S) >= 1 andalso
                       length(maps:get(workers, S)) =:= 4;
            _ -> false end end, 100),
    {ok, After} = nestd_worker:workers(sepd_crash),
    ?assertEqual(4, length(After)),
    ?assert(lists:all(fun is_process_alive/1, After)),
    ?assert(After =/= Before),
    ?assertEqual({ok, 42}, nestd_worker:dispatch(sepd_crash, 14)),
    %% Mixed crash+good concurrently: good results exact.
    Mixed = parallel(40, fun(I) ->
        case I rem 2 of
            0 -> nestd_worker:dispatch(sepd_crash, boom);
            1 -> nestd_worker:dispatch(sepd_crash, I)
        end end),
    [case I rem 2 of
         0 -> ?assertMatch({error, {worker_crashed, _}},
                           lists:nth(I, Mixed));
         1 -> ?assertEqual({ok, I * 3}, lists:nth(I, Mixed))
     end || I <- lists:seq(1, 40)],
    %% Timeout: typed error, no stray late reply in caller mailbox,
    %% pool keeps serving on other workers (src bug fix).
    ?assertEqual({error, dispatch_timeout},
                 nestd_worker:dispatch(sepd_crash, slow, 50)),
    ?assertEqual({ok, 21}, nestd_worker:dispatch(sepd_crash, 7)),
    timer:sleep(600),
    receive {_, slow_done} -> error(stray_late_reply_in_mailbox)
    after 0 -> ok end,
    ?assertEqual({ok, 30}, nestd_worker:dispatch(sepd_crash, 10)),
    ok = nestd_worker:stop_pool(sepd_crash),
    ok.

js_dispatch() ->
    %% Registry validation matrix.
    ?assertEqual([node, deno, bun], nestd_js_worker:runtimes()),
    ?assert(lists:member(fs, nestd_js_worker:allowed_shims())),
    ?assert(not lists:member(child_process,
                             nestd_js_worker:allowed_shims())),
    Base = #{runtime => node, entry => "index.js", executor => local,
             node_shims => [],
             source => <<"module.exports = (req) => "
                         "({sum: req.a + req.b, n: req.n});">>},
    ?assertEqual(ok, nestd_js_worker:validate_contract(Base)),
    ?assertMatch({error, _}, nestd_js_worker:validate_contract(
                   Base#{runtime => python})),
    ?assertMatch({error, _}, nestd_js_worker:validate_contract(
                   Base#{entry => "../evil.js"})),
    ?assertMatch({error, {denied_node_shims, _}},
                 nestd_js_worker:validate_contract(
                   Base#{node_shims => [child_process]})),
    ?assertMatch({error, _}, nestd_js_worker:validate_contract(#{})),
    ?assertMatch({error, _},
                 nestd_js_worker:dispatch("sepd-js-ghost", #{})),
    %% Register 20 handlers; list/lookup/unregister/re-register.
    Names = ["sepd-js-" ++ integer_to_list(I) || I <- lists:seq(1, 20)],
    [?assertEqual(ok, nestd_js_worker:register_handler(N, Base))
     || N <- Names],
    Listed = nestd_js_worker:list_handlers(),
    [?assert(lists:member(N, Listed)) || N <- Names],
    ?assertMatch({ok, _, _}, nestd_js_worker:lookup(hd(Names))),
    %% Container executor without exec fun: typed, no fake run.
    ok = nestd_js_worker:register_handler(
           "sepd-js-container", maps:remove(executor, Base)),
    ?assertMatch({error, {container_unavailable, _}},
                 nestd_js_worker:dispatch("sepd-js-container", #{})),
    %% Injected exec fun path.
    Exec = fun(C, Req) -> {ok, {maps:get(runtime, C), Req}} end,
    ?assertEqual({ok, {node, ping}},
                 nestd_js_worker:dispatch("sepd-js-container", ping,
                                          Exec)),
    case nestd_js_worker:local_available() of
        {error, {executor_unavailable, node_not_found}} ->
            ?assertEqual({error, {executor_unavailable, node_not_found}},
                         nestd_js_worker:dispatch(hd(Names), #{}));
        {ok, _Node} ->
            %% Parallel local dispatch, exact arithmetic per request.
            Results = parallel(24, fun(I) ->
                nestd_js_worker:dispatch(
                  lists:nth((I rem 20) + 1, Names),
                  #{<<"a">> => I, <<"b">> => I * 2, <<"n">> => I})
            end),
            [?assertEqual({ok, #{<<"sum">> => I * 3, <<"n">> => I}},
                          lists:nth(I, Results))
             || I <- lists:seq(1, 24)],
            %% Crash isolation: throwing handler, then good dispatch.
            ok = nestd_js_worker:register_handler(
                   "sepd-js-boom",
                   Base#{source => <<"module.exports = () => {"
                                     " throw new Error('js-kaboom'); };">>}),
            {error, {js_handler_error, BoomMsg}} =
                nestd_js_worker:dispatch("sepd-js-boom", #{}),
            ?assert(contains(BoomMsg, "js-kaboom")),
            ?assertMatch({ok, _},
                         nestd_js_worker:dispatch(hd(Names),
                             #{<<"a">> => 1, <<"b">> => 2,
                               <<"n">> => 3})),
            %% Timeout kills the node process.
            ok = nestd_js_worker:register_handler(
                   "sepd-js-slow",
                   Base#{timeout_ms => 300,
                         source => <<"module.exports = async () => {"
                                     " await new Promise(r =>"
                                     " setTimeout(r, 5000));"
                                     " return 1; };">>}),
            T0 = erlang:monotonic_time(millisecond),
            ?assertEqual({error, {js_timeout, 300}},
                         nestd_js_worker:dispatch("sepd-js-slow", #{})),
            ?assert(erlang:monotonic_time(millisecond) - T0 < 3000),
            %% fetch + require denied by default.
            ok = nestd_js_worker:register_handler(
                   "sepd-js-fetch",
                   Base#{source => <<"module.exports = async () => {"
                                     " await fetch('https://example.com/');"
                                     " return 1; };">>}),
            {error, {js_handler_error, FetchMsg}} =
                nestd_js_worker:dispatch("sepd-js-fetch", #{}),
            ?assert(contains(FetchMsg, "fetch_denied")),
            ok = nestd_js_worker:register_handler(
                   "sepd-js-req",
                   Base#{source => <<"const cp = require('child_process');"
                                     "module.exports = () => 1;">>}),
            {error, {js_handler_error, ReqMsg}} =
                nestd_js_worker:dispatch("sepd-js-req", #{}),
            ?assert(contains(ReqMsg, "require_denied")),
            %% container_then_local falls back to local.
            ok = nestd_js_worker:register_handler(
                   "sepd-js-fallback",
                   Base#{executor => container_then_local}),
            ?assertMatch({ok, #{<<"sum">> := 3}},
                         nestd_js_worker:dispatch(
                           "sepd-js-fallback",
                           #{<<"a">> => 1, <<"b">> => 2, <<"n">> => 0}))
    end,
    %% Non-JSONable request rejected before spawning.
    ?assertMatch({error, {invalid_request, _}},
                 nestd_js_worker:dispatch(hd(Names), {tuple, req})),
    [nestd_js_worker:unregister_handler(N)
     || N <- Names ++ ["sepd-js-container","sepd-js-boom",
                       "sepd-js-slow","sepd-js-fetch","sepd-js-req",
                       "sepd-js-fallback"]],
    ?assertMatch({error, _}, nestd_js_worker:dispatch(hd(Names), #{})),
    ok.

python_dispatch() ->
    ?assertEqual([container, local, container_then_local],
                 nestd_python_worker:executors()),
    Base = #{entry => "handler.py", executor => local,
             source => <<"def handler(req):\n"
                         "    return {'sum': req['a'] + req['b'],"
                         " 'n': req['n']}\n">>},
    ?assertEqual(ok, nestd_python_worker:validate_contract(Base)),
    ?assertMatch({error, _}, nestd_python_worker:validate_contract(
                   Base#{entry => "../evil.py"})),
    ?assertMatch({error, _}, nestd_python_worker:validate_contract(#{})),
    ?assertMatch({error, _},
                 nestd_python_worker:dispatch("sepd-py-ghost", #{})),
    Names = ["sepd-py-" ++ integer_to_list(I) || I <- lists:seq(1, 20)],
    [?assertEqual(ok, nestd_python_worker:register_handler(N, Base))
     || N <- Names],
    Listed = nestd_python_worker:list_handlers(),
    [?assert(lists:member(N, Listed)) || N <- Names],
    ok = nestd_python_worker:register_handler(
           "sepd-py-container", maps:remove(executor, Base)),
    ?assertMatch({error, {container_unavailable, _}},
                 nestd_python_worker:dispatch("sepd-py-container", #{})),
    Exec = fun(_C, Req) -> {ok, {exec, Req}} end,
    ?assertEqual({ok, {exec, ping}},
                 nestd_python_worker:dispatch("sepd-py-container",
                                              ping, Exec)),
    case nestd_python_worker:local_available() of
        {error, {executor_unavailable, python3_not_found}} ->
            ?assertMatch({error, {executor_unavailable, _}},
                         nestd_python_worker:dispatch(hd(Names), #{}));
        {ok, _Py} ->
            Results = parallel(24, fun(I) ->
                nestd_python_worker:dispatch(
                  lists:nth((I rem 20) + 1, Names),
                  #{<<"a">> => I, <<"b">> => I * 2, <<"n">> => I})
            end),
            [?assertEqual({ok, #{<<"sum">> => I * 3, <<"n">> => I}},
                          lists:nth(I, Results))
             || I <- lists:seq(1, 24)],
            %% Async handler.
            ok = nestd_python_worker:register_handler(
                   "sepd-py-async",
                   Base#{source => <<"async def handler(req):\n"
                                     "    return {'n': req['n'] * 2}\n">>}),
            ?assertEqual({ok, #{<<"n">> => 42}},
                         nestd_python_worker:dispatch(
                           "sepd-py-async", #{<<"n">> => 21})),
            %% Crash isolation.
            ok = nestd_python_worker:register_handler(
                   "sepd-py-boom",
                   Base#{source => <<"def handler(req):\n"
                                     "    raise ValueError('py-kaboom')\n">>}),
            {error, {python_handler_error, BoomMsg}} =
                nestd_python_worker:dispatch("sepd-py-boom", #{}),
            ?assert(contains(BoomMsg, "py-kaboom")),
            ?assertMatch({ok, _},
                         nestd_python_worker:dispatch(
                           hd(Names), #{<<"a">> => 1, <<"b">> => 2,
                                        <<"n">> => 3})),
            %% Timeout.
            ok = nestd_python_worker:register_handler(
                   "sepd-py-slow",
                   Base#{timeout_ms => 300,
                         source => <<"import time\n"
                                     "def handler(req):\n"
                                     "    time.sleep(5)\n"
                                     "    return 1\n">>}),
            T0 = erlang:monotonic_time(millisecond),
            ?assertEqual({error, {python_timeout, 300}},
                         nestd_python_worker:dispatch("sepd-py-slow",
                                                      #{})),
            ?assert(erlang:monotonic_time(millisecond) - T0 < 3000),
            %% fetch helper denied unless allowlisted.
            ok = nestd_python_worker:register_handler(
                   "sepd-py-fetch",
                   Base#{source => <<"def handler(req):\n"
                                     "    return fetch('https://example.com/')\n">>}),
            {error, {python_handler_error, FetchMsg}} =
                nestd_python_worker:dispatch("sepd-py-fetch", #{}),
            ?assert(contains(FetchMsg, "fetch_denied")),
            %% container_then_local fallback.
            ok = nestd_python_worker:register_handler(
                   "sepd-py-fallback",
                   Base#{executor => container_then_local}),
            ?assertMatch({ok, #{<<"sum">> := 3}},
                         nestd_python_worker:dispatch(
                           "sepd-py-fallback",
                           #{<<"a">> => 1, <<"b">> => 2, <<"n">> => 0}))
    end,
    [nestd_python_worker:unregister_handler(N)
     || N <- Names ++ ["sepd-py-container","sepd-py-async",
                       "sepd-py-boom","sepd-py-slow","sepd-py-fetch",
                       "sepd-py-fallback"]],
    ?assertMatch({error, _},
                 nestd_python_worker:dispatch(hd(Names), #{})),
    ok.

wasm_add_bytes() ->
    <<0, "asm", 1, 0, 0, 0,
      1, 7, 1, 16#60, 2, 16#7f, 16#7f, 1, 16#7f,
      3, 2, 1, 0,
      7, 7, 1, 3, "add", 0, 0,
      10, 9, 1, 7, 0, 16#20, 0, 16#20, 1, 16#6a, 16#0b>>.

wasm_dispatch() ->
    ?assertEqual([sql, kv, queue, fetch, container_exec],
                 nestd_wasm:capabilities()),
    ?assertEqual([auto, wasmtime, node], nestd_wasm:backends()),
    ?assertEqual(ok, nestd_wasm:validate_wasm(wasm_add_bytes())),
    ?assertEqual({error, invalid_wasm_magic},
                 nestd_wasm:validate_wasm(<<"nope">>)),
    ?assertEqual({error, invalid_wasm_magic},
                 nestd_wasm:validate_wasm(not_binary)),
    ?assertEqual({error, invalid_wasm_magic},
                 nestd_wasm:register(<<"sepd-bad">>,
                                     #{bytes => <<"nope">>})),
    ?assertEqual({error, {invalid_capabilities, [root]}},
                 nestd_wasm:register(<<"sepd-bad2">>,
                     #{bytes => wasm_add_bytes(),
                       capabilities => [root]})),
    ?assertMatch({error, {invalid_backend, _}},
                 nestd_wasm:register(<<"sepd-bad3">>,
                     #{bytes => wasm_add_bytes(), backend => bogus})),
    ?assertMatch({error, {module_too_large, _, 4}},
                 nestd_wasm:register(<<"sepd-bad4">>,
                     #{bytes => wasm_add_bytes(),
                       limits => #{max_bytes => 4}})),
    ?assertMatch({error, _},
                 nestd_wasm:register(<<"sepd-bad5">>, #{})),
    ?assertEqual({error, {handler_not_found, <<"sepd-ghost">>}},
                 nestd_wasm:dispatch(<<"sepd-ghost">>, #{}, #{})),
    %% Injected executor + capability-guarded env.
    Self = self(),
    Executor = fun(_Req, Guarded) ->
                   {ok, {Guarded(kv, <<"k">>), Guarded(sql, <<"q">>)}}
               end,
    ok = nestd_wasm:register(<<"sepd-wasm-guarded">>,
             #{bytes => wasm_add_bytes(), capabilities => [kv],
               executor => Executor}),
    {ok, Info} = nestd_wasm:lookup(<<"sepd-wasm-guarded">>),
    ?assertEqual([kv], maps:get(capabilities, Info)),
    ?assert(lists:member(<<"sepd-wasm-guarded">>, nestd_wasm:list())),
    Env = fun(Cap, Args) -> Self ! {sepd_env, Cap}, {ok, {Cap, Args}} end,
    ?assertEqual({ok, {{ok, {kv, <<"k">>}},
                       {error, {capability_denied, sql}}}},
                 nestd_wasm:dispatch(<<"sepd-wasm-guarded">>,
                                     #{capability => kv}, Env)),
    receive {sepd_env, kv} -> ok after 1000 -> error(env_not_called) end,
    receive {sepd_env, sql} -> error(denied_cap_reached_env)
    after 100 -> ok end,
    ?assertEqual({error, {capability_denied, sql}},
                 nestd_wasm:dispatch(<<"sepd-wasm-guarded">>,
                                     #{capability => sql}, Env)),
    %% Real node WASM execution, parallel + crash/typed errors.
    ok = nestd_wasm:register(<<"sepd-wasm-add">>,
             #{bytes => wasm_add_bytes(), capabilities => [kv],
               backend => node, limits => #{timeout_ms => 10000}}),
    case nestd_wasm:executor_available(node) of
        {error, {executor_unavailable, node_not_found}} ->
            ?assertMatch({error, {executor_unavailable, _}},
                         nestd_wasm:dispatch(
                           <<"sepd-wasm-add">>,
                           #{function => <<"add">>, args => [1, 2]},
                           #{}));
        {ok, {node, _}} ->
            Results = parallel(24, fun(I) ->
                nestd_wasm:dispatch(<<"sepd-wasm-add">>,
                    #{function => <<"add">>, args => [I, I * 10]},
                    #{}) end),
            [?assertEqual({ok, I * 11}, lists:nth(I, Results))
             || I <- lists:seq(1, 24)],
            ?assertEqual({ok, -1},
                         nestd_wasm:dispatch(<<"sepd-wasm-add">>,
                             {call, <<"add">>, [5, -6]}, #{})),
            ?assertEqual({error, {capability_denied, sql}},
                         nestd_wasm:dispatch(<<"sepd-wasm-add">>,
                             #{capability => sql,
                               function => <<"add">>, args => [1, 2]},
                             #{})),
            ?assertEqual({error, {wasm_export_not_found, <<"nope">>}},
                         nestd_wasm:dispatch(<<"sepd-wasm-add">>,
                             {call, <<"nope">>, []}, #{})),
            ?assertMatch({error, {invalid_call_args, _}},
                         nestd_wasm:dispatch(<<"sepd-wasm-add">>,
                             #{function => <<"add">>,
                               args => [<<"x">>]}, #{})),
            %% Still healthy after the error dispatches.
            ?assertEqual({ok, 42},
                         nestd_wasm:dispatch(<<"sepd-wasm-add">>,
                             #{function => <<"add">>, args => [20, 22]},
                             #{}))
    end,
    %% set_executor injection + unregister.
    ok = nestd_wasm:set_executor(<<"sepd-wasm-add">>,
             fun(_Req, _Guarded) -> {ok, <<"injected">>} end),
    ?assertEqual({ok, <<"injected">>},
                 nestd_wasm:dispatch(<<"sepd-wasm-add">>,
                                     #{capability => kv}, #{})),
    ?assertMatch({error, _},
                 nestd_wasm:set_executor(<<"sepd-ghost">>,
                                         fun(_, _) -> ok end)),
    ok = nestd_wasm:unregister(<<"sepd-wasm-add">>),
    ok = nestd_wasm:unregister(<<"sepd-wasm-guarded">>),
    ?assertMatch({error, {handler_not_found, _}},
                 nestd_wasm:dispatch(<<"sepd-wasm-add">>, #{}, #{})),
    ok.

%% ================= store + LTX + snap + parquet =================
run_store_ltx_snap() ->
    suite(store_ltx_snap, "store", 19431, fun store_all/0).

store_all() ->
    store_cas_list(), store_corrupt_invalid(), ltx_pages_levels(),
    ltx_v3_large(), ltx_wal_crc_lz4(), snap_large(),
    parquet_large(), ok.

rand_bin(N) -> %% deterministic incompressible bytes
    Blocks = [crypto:hash(sha256, <<I:64>>) ||
                 I <- lists:seq(1, (N div 32) + 1)],
    binary:part(iolist_to_binary(Blocks), 0, N).

flip_byte(Bin, Pos) ->
    <<Head:Pos/binary, B, Rest/binary>> = Bin,
    <<Head/binary, (B bxor 16#ff), Rest/binary>>.

store_cas_list() ->
    %% 200 keys parallel put/get, exact values, versions increase.
    Results = parallel(40, fun(I) ->
        [begin K = "bulk/k-" ++ integer_to_list(I * 10 + J),
               {ok, _V} = nestd_store:put(K, {val, I * 10 + J}),
               nestd_store:get(K) end || J <- lists:seq(1, 5)] end),
    Flat = lists:append(Results),
    ?assertEqual(200, length(Flat)),
    [?assertMatch({ok, _, {val, _}}, R) || R <- Flat],
    Listed = nestd_store:list("bulk"),
    ?assertEqual(200, length(Listed)),
    ?assertEqual(lists:sort(Listed), lists:usort(Listed)),
    ?assertEqual(200, length(nestd_store:list("bulk/"))),
    ?assertEqual([], nestd_store:list("bulk-nope")),
    %% Prefix isolation: a/b vs a/bc vs ab/c.
    {ok, _} = nestd_store:put("pfx/a/b", 1),
    {ok, _} = nestd_store:put("pfx/a/bc", 2),
    {ok, _} = nestd_store:put("pfx/ab/c", 3),
    ?assertEqual(["pfx/a/b", "pfx/a/bc"],
                 lists:sort(nestd_store:list("pfx/a"))),
    ?assertEqual(["pfx/a/b"], nestd_store:list("pfx/a/b")),
    ?assertEqual(3, length(nestd_store:list("pfx"))),
    %% Overwrite + version monotonic per key via CAS chain.
    ?assertEqual({ok, 1}, nestd_store:put_cas("chain", v0, none)),
    [?assertEqual({ok, I + 1},
                  nestd_store:put_cas("chain",
                                      list_to_atom("v" ++
                                                   integer_to_list(I)),
                                      I))
     || I <- lists:seq(1, 50)],
    ?assertMatch({ok, 51, v50}, nestd_store:get("chain")),
    %% Stale / future / nonexistent-integer CAS: conflict, no write.
    ?assertEqual({error, conflict},
                 nestd_store:put_cas("chain", bad, 50)),
    ?assertEqual({error, conflict},
                 nestd_store:put_cas("chain", bad, 999)),
    ?assertEqual({error, conflict},
                 nestd_store:put_cas("chain", bad, none)),
    ?assertEqual({error, conflict},
                 nestd_store:put_cas("never-existed", bad, 1)),
    ?assertMatch({ok, 51, v50}, nestd_store:get("chain")),
    ?assertMatch({error, {invalid_key, _}},
                 nestd_store:put_cas("chain", bad, not_a_version)),
    %% CAS-none race: 100 claimants, exactly one winner.
    Race = parallel(100, fun(I) ->
        nestd_store:put_cas("race/winner", I, none) end),
    Winners = [R || {ok, 1} = R <- Race],
    ?assertEqual(1, length(Winners)),
    ?assertEqual(99, length([R || {error, conflict} = R <- Race])),
    {ok, 1, WinnerVal} = nestd_store:get("race/winner"),
    ?assert(WinnerVal >= 1 andalso WinnerVal =< 100),
    %% CAS increment race: 50 parallel increments land exactly.
    ?assertEqual({ok, 1}, nestd_store:put_cas("counter", 0, none)),
    Inc = fun Inc() ->
              {ok, Ver, Val} = nestd_store:get("counter"),
              case nestd_store:put_cas("counter", Val + 1, Ver) of
                  {ok, _} -> done;
                  {error, conflict} -> Inc()
              end end,
    IncResults = parallel(50, fun(_) -> Inc() end),
    ?assertEqual(lists:duplicate(50, done), IncResults),
    ?assertMatch({ok, 51, 50}, nestd_store:get("counter")),
    %% Binary objects: empty, 1 MiB, all-bytes; missing; overwrite.
    ok = nestd_store:put_binary("bin/empty", <<>>),
    ?assertEqual({ok, <<>>}, nestd_store:get_binary("bin/empty")),
    Big = rand_bin(1048576),
    ok = nestd_store:put_binary("bin/big", Big),
    ?assertEqual({ok, Big}, nestd_store:get_binary("bin/big")),
    ok = nestd_store:put_binary("bin/big", <<"small">>),
    ?assertEqual({ok, <<"small">>}, nestd_store:get_binary("bin/big")),
    ?assertEqual(not_found, nestd_store:get_binary("bin/nope")),
    ?assertEqual(not_found, nestd_store:get("nope")),
    %% Term variety roundtrip.
    Terms = [42, -1, 3.14, atom, <<"bin">>, "string", [1, [2, [3]]],
             #{a => 1, b => [x, y]}, {tuple, 1, <<"two">>}, true,
             null, <<0, 255, 0, 255>>],
    [begin K = "terms/t" ++ integer_to_list(I),
           {ok, _} = nestd_store:put(K, T),
           ?assertMatch({ok, _, T}, nestd_store:get(K))
     end || {I, T} <- lists:zip(lists:seq(1, length(Terms)), Terms)],
    %% Wildcard / space / unicode keys list+get+delete correctly.
    Weird = ["weird/a*b", "weird/a?b", "weird/a[b]", "weird/with space",
             "weird/héllo"],
    [begin {ok, _} = nestd_store:put(K, K),
           ?assertMatch({ok, _, K}, nestd_store:get(K)) end
     || K <- Weird],
    ?assertEqual(lists:sort(Weird),
                 lists:sort(nestd_store:list("weird"))),
    %% Delete: gone, idempotent, CAS-none can recreate at version 1.
    ok = nestd_store:delete("chain"),
    ?assertEqual(not_found, nestd_store:get("chain")),
    ok = nestd_store:delete("chain"),
    ?assertEqual({ok, 1}, nestd_store:put_cas("chain", fresh, none)),
    [ok = nestd_store:delete(K) || K <- Weird],
    ?assertEqual([], nestd_store:list("weird")),
    %% Ghost tmp/lock files never listed as keys.
    Dir = get(sepd_dir),
    write_file(filename:join([Dir, "ghost", "k.tmp.123.456"]), <<"x">>),
    write_file(filename:join([Dir, ".locks", "somelock", "owner"]),
               <<"x">>),
    {ok, _} = nestd_store:put("ghost/real", 1),
    ?assertEqual(["ghost/real"], nestd_store:list("ghost")),
    ?assert(not lists:any(fun(K) -> lists:prefix(".locks/", K) end,
                          nestd_store:list(""))),
    ok.

store_corrupt_invalid() ->
    Dir = get(sepd_dir),
    %% Invalid keys rejected everywhere, typed, nothing written.
    BadKeys = ["", "/abs", "a//b", "a/./b", "a/../b", "../x", "a/",
               ".", "..", "a/" ++ lists:duplicate(256, $x),
               "a/" ++ [0] ++ "b"],
    [begin ?assertMatch({error, {invalid_key, _}},
                         nestd_store:put(K, v)),
           ?assertMatch({error, {invalid_key, _}},
                         nestd_store:get(K)),
           ?assertMatch({error, {invalid_key, _}},
                         nestd_store:delete(K)),
           ?assertMatch({error, {invalid_key, _}},
                         nestd_store:put_binary(K, <<"v">>)),
           ?assertMatch({error, {invalid_key, _}},
                         nestd_store:get_binary(K)),
           ?assertMatch({error, {invalid_key, _}},
                         nestd_store:put_cas(K, v, none))
     end || K <- BadKeys],
    ?assertEqual([], nestd_store:list("../")),
    ?assertEqual([], nestd_store:list("a/../b")),
    ?assertMatch({error, {invalid_key, _}},
                 nestd_store:put_binary("ok-key", not_binary)),
    %% Corrupt variants: garbage, truncated term, wrong shape,
    %% negative version. All typed corrupt, never not_found/crash,
    %% CAS against corrupt is corrupt (no resurrection spin).
    Corrupts = [{"corrupt/garbage", <<"not a term at all">>},
                {"corrupt/truncated",
                 binary:part(term_to_binary({1, value}), 0, 5)},
                {"corrupt/shape", term_to_binary({atom, value})},
                {"corrupt/negver", term_to_binary({-3, value})},
                {"corrupt/extra", term_to_binary({1, value, extra})},
                {"corrupt/empty", <<>>}],
    [begin write_file(filename:join(Dir, K), Bytes),
           ?assertEqual({error, {corrupt, K}}, nestd_store:get(K)),
           ?assertEqual({error, {corrupt, K}},
                        nestd_store:put_cas(K, new, 1)),
           ?assertEqual({error, conflict},
                        nestd_store:put_cas(K, new, none))
     end || {K, Bytes} <- Corrupts],
    %% Unconditional put repairs a corrupt key; delete removes it.
    {ok, _} = nestd_store:put("corrupt/garbage", repaired),
    ?assertMatch({ok, _, repaired}, nestd_store:get("corrupt/garbage")),
    ok = nestd_store:delete("corrupt/shape"),
    ?assertEqual(not_found, nestd_store:get("corrupt/shape")),
    %% Key that is a directory / parent that is a file: typed errors.
    ok = filelib:ensure_dir(filename:join([Dir, "adir", "x"])),
    ?assertMatch({error, _}, nestd_store:put("adir", v)),
    ?assertMatch({error, _}, nestd_store:put_cas("adir", v, none)),
    ?assertMatch({error, _}, nestd_store:put_binary("adir", <<"v">>)),
    ?assertMatch({error, _}, nestd_store:delete("adir")),
    {ok, _} = nestd_store:put("afile", v),
    ?assertMatch({error, _}, nestd_store:put("afile/sub", v)),
    ?assertMatch({ok, _, v}, nestd_store:get("afile")),
    ok.

ltx_pages_levels() ->
    %% 500 pages, varied sizes incl. empty and 64 KiB.
    Pages = [{I, case I rem 5 of
                     0 -> <<>>;
                     1 -> rand_bin(I rem 997 + 1);
                     2 -> binary:copy(<<I>>, 4096);
                     3 -> list_to_binary("page-" ++
                                         integer_to_list(I));
                     4 -> rand_bin(65536)
                 end} || I <- lists:seq(1, 500)],
    Enc = nestd_ltx:encode_pages(Pages),
    ?assertEqual({ok, Pages}, nestd_ltx:decode_pages(Enc)),
    ?assertEqual({ok, []}, nestd_ltx:decode_pages(
                             nestd_ltx:encode_pages([]))),
    %% Corrupt/truncated page files: typed errors, never crashes
    %% (src bug fix).
    ?assertMatch({error, _},
                 nestd_ltx:decode_pages(flip_byte(Enc, 100))),
    ?assertMatch({error, _},
                 nestd_ltx:decode_pages(
                   binary:part(Enc, 0, byte_size(Enc) div 2))),
    ?assertMatch({error, _}, nestd_ltx:decode_pages(<<"junk">>)),
    ?assertMatch({error, _}, nestd_ltx:decode_pages(<<>>)),
    %% Levels roundtrip + bad files.
    [begin LE = nestd_ltx:encode_level(L, Pages),
           ?assertEqual({ok, L, Pages}, nestd_ltx:decode_level(LE))
     end || L <- lists:seq(0, 5)],
    ?assertEqual({error, bad_level_file},
                 nestd_ltx:decode_level(<<"junk">>)),
    ?assertMatch({error, _},
                 nestd_ltx:decode_level(
                   flip_byte(nestd_ltx:encode_level(1, Pages), 50))),
    %% Compact: latest wins across many files.
    Files = [[{I, list_to_binary("f" ++ integer_to_list(F) ++
                                 "-" ++ integer_to_list(I))}
              || I <- lists:seq(1, 50)] || F <- lists:seq(1, 10)],
    Compacted = nestd_ltx:compact(Files),
    ?assertEqual(50, length(Compacted)),
    ?assertEqual({1, <<"f10-1">>}, hd(Compacted)),
    ?assertEqual({50, <<"f10-50">>}, lists:last(Compacted)),
    ?assertEqual([], nestd_ltx:compact([])),
    ?assertEqual([], nestd_ltx:compact([[], []])),
    %% compact_levels + promote with tombstones (empty = deleted).
    Levels = nestd_ltx:compact_levels(
               [{0, [[{1, <<"a">>}, {2, <<"b">>}],
                     [{2, <<>>}, {3, <<"c">>}]]},
                {1, [[{1, <<"old">>}, {9, <<"z">>}]]}]),
    ?assertEqual([{0, [{1, <<"a">>}, {3, <<"c">>}]},
                  {1, [{1, <<"old">>}, {9, <<"z">>}]}], Levels),
    {Promoted, []} = nestd_ltx:promote(
                       [[{1, <<"new">>}], [{9, <<>>}]],
                       [{1, <<"old">>}, {9, <<"z">>}, {5, <<"keep">>}]),
    ?assertEqual([{1, <<"new">>}, {5, <<"keep">>}], Promoted),
    ok.

ltx_v3_large() ->
    PageSize = 4096,
    %% 200 pages: half compressible, half random; shuffled input.
    Pages = [{I, case I rem 2 of
                     0 -> binary:copy(<<I>>, PageSize);
                     1 -> rand_bin(PageSize)
                 end} || I <- lists:seq(1, 200)],
    Shuffled = [lists:nth(((I * 37) rem 200) + 1, Pages)
                || I <- lists:seq(0, 199)],
    Opts = #{page_size => PageSize, commit => 200, min_txid => 10,
             max_txid => 42, timestamp_ms => 1700000000000,
             pre_apply_checksum => 12345, wal_offset => 8192,
             wal_size => 16384, wal_salt1 => 111, wal_salt2 => 222,
             node_id => 777},
    {ok, Bin} = nestd_ltx:encode_v3(Shuffled, Opts),
    {ok, Header} = nestd_ltx:header_v3(Bin),
    ?assertEqual(PageSize, maps:get(page_size, Header)),
    ?assertEqual(200, maps:get(commit, Header)),
    ?assertEqual(10, maps:get(min_txid, Header)),
    ?assertEqual(42, maps:get(max_txid, Header)),
    ?assertEqual(1700000000000, maps:get(timestamp_ms, Header)),
    ?assertEqual(12345, maps:get(pre_apply_checksum, Header)),
    ?assertEqual(8192, maps:get(wal_offset, Header)),
    ?assertEqual(16384, maps:get(wal_size, Header)),
    ?assertEqual(111, maps:get(wal_salt1, Header)),
    ?assertEqual(222, maps:get(wal_salt2, Header)),
    ?assertEqual(777, maps:get(node_id, Header)),
    {ok, Decoded} = nestd_ltx:decode_v3(Bin),
    ?assertEqual(lists:sort(Pages), maps:get(pages, Decoded)),
    ?assert(is_integer(maps:get(post_apply_checksum, Decoded))),
    ?assert(is_integer(maps:get(file_checksum, Decoded))),
    %% Defaults: page size inferred, commit = last pgno.
    {ok, Bin2} = nestd_ltx:encode_v3(Pages),
    {ok, Dec2} = nestd_ltx:decode_v3(Bin2),
    ?assertEqual(lists:sort(Pages), maps:get(pages, Dec2)),
    %% Empty page set, other page sizes.
    {ok, EmptyBin} = nestd_ltx:encode_v3([], #{page_size => 512}),
    {ok, EmptyDec} = nestd_ltx:decode_v3(EmptyBin),
    ?assertEqual([], maps:get(pages, EmptyDec)),
    [begin Ps = [{I, binary:copy(<<I>>, PS)} || I <- lists:seq(1, 8)],
           {ok, B} = nestd_ltx:encode_v3(Ps, #{page_size => PS}),
           {ok, Dd} = nestd_ltx:decode_v3(B),
           ?assertEqual(Ps, maps:get(pages, Dd))
     end || PS <- [512, 1024, 8192, 65536]],
    %% Duplicate pgno: last wins. Lock page: skipped, never stored.
    Lock = nestd_ltx:lock_page(PageSize),
    ?assert(Lock > 200),
    DupPages = [{1, binary:copy(<<1>>, PageSize)},
                {1, binary:copy(<<2>>, PageSize)},
                {Lock, binary:copy(<<3>>, PageSize)}],
    {ok, DupBin} = nestd_ltx:encode_v3(DupPages,
                                        #{page_size => PageSize}),
    {ok, DupDec} = nestd_ltx:decode_v3(DupBin),
    ?assertEqual([{1, binary:copy(<<2>>, PageSize)}],
                 maps:get(pages, DupDec)),
    %% Caller-supplied post checksum is carried through.
    {ok, PostBin} = nestd_ltx:encode_v3(
                      Pages, Opts#{post_apply_checksum => 424242}),
    {ok, PostDec} = nestd_ltx:decode_v3(PostBin),
    ?assertEqual(424242, maps:get(post_apply_checksum, PostDec)),
    %% Invalid inputs: typed errors.
    ?assertMatch({error, {bad_page_size, _}},
                 nestd_ltx:encode_v3(Pages, #{page_size => 1000})),
    ?assertMatch({error, {bad_page_size, _}},
                 nestd_ltx:encode_v3(Pages, #{page_size => 256})),
    ?assertMatch({error, {bad_txid_range, _, _}},
                 nestd_ltx:encode_v3(Pages, #{min_txid => 9,
                                              max_txid => 3})),
    ?assertMatch({error, {bad_page_sizes, _, _}},
                 nestd_ltx:encode_v3([{1, <<"short">>}],
                                     #{page_size => PageSize})),
    %% Corrupt/truncated/garbage decode: typed, no partial pages.
    ?assertMatch({error, {file_checksum_mismatch, _, _}},
                 nestd_ltx:decode_v3(flip_byte(Bin, 500))),
    ?assertMatch({error, _},
                 nestd_ltx:decode_v3(
                   binary:part(Bin, 0, byte_size(Bin) - 10))),
    ?assertMatch({error, _}, nestd_ltx:decode_v3(<<"junk">>)),
    ?assertMatch({error, _}, nestd_ltx:decode_v3(not_binary)),
    ?assertMatch({error, _}, nestd_ltx:header_v3(<<"junk">>)),
    ?assertMatch({error, _},
                 nestd_ltx:header_v3(binary:copy(<<"X">>, 200))),
    ok.

wal_checksum(Bin, S1, S2) -> wal_checksum(Bin, S1, S2, true).
wal_checksum(<<>>, S1, S2, _) ->
    {S1 band 16#ffffffff, S2 band 16#ffffffff};
wal_checksum(<<X:32, Y:32, Rest/binary>>, S1, S2, BE) ->
    A = (S1 + X + S2) band 16#ffffffff,
    B = (S2 + Y + A) band 16#ffffffff,
    wal_checksum(Rest, A, B, BE).

ltx_wal_crc_lz4() ->
    %% CRC64 known vector + incremental + empty.
    ?assertEqual(16#b90956c775a41001, nestd_ltx:crc64(<<"123456789">>)),
    ?assertEqual(0, nestd_ltx:crc64(<<>>)),
    ?assertEqual(nestd_ltx:crc64(<<"123456789">>),
                 nestd_ltx:crc64(<<"456789">>,
                                 nestd_ltx:crc64(<<"123">>))),
    %% LZ4 roundtrips: empty/tiny/text/random/large.
    [begin C = nestd_ltx:lz4_compress(Data),
           ?assertEqual({ok, Data},
                        nestd_ltx:lz4_decompress(C, byte_size(Data)))
     end || Data <- [<<>>, <<"a">>, <<"hello hello hello">>,
                     binary:copy(<<"abcd">>, 25000),
                     rand_bin(4096), rand_bin(100000)]],
    ?assertMatch({error, _},
                 nestd_ltx:lz4_decompress(<<16#f0, 255>>, 4096)),
    TextPage = binary:copy(<<"nestd ">>, 682),
    ?assertMatch({error, _},
                 nestd_ltx:lz4_decompress(
                   nestd_ltx:lz4_compress(TextPage), 100)),
    %% WAL: 10 frames, commit markers, checksum chain verified.
    PageSize = 512,
    Header24 = <<16#377f0682:32, 3007000:32, PageSize:32, 0:32,
                 11:32, 22:32>>,
    {C1, C2} = wal_checksum(Header24, 0, 0),
    {FramesBin, _, _} =
        lists:foldl(
          fun(I, {Acc, P1, P2}) ->
              Page = binary:copy(<<I>>, PageSize),
              Commit = case I rem 5 of 0 -> I; _ -> 0 end,
              {H1, H2} = wal_checksum(<<I:32, Commit:32>>, P1, P2),
              {F1, F2} = wal_checksum(Page, H1, H2),
              Frame = <<I:32, Commit:32, 11:32, 22:32, F1:32, F2:32,
                        Page/binary>>,
              {<<Acc/binary, Frame/binary>>, F1, F2}
          end, {<<>>, C1, C2}, lists:seq(1, 10)),
    Wal = <<Header24/binary, C1:32, C2:32, FramesBin/binary>>,
    {ok, Parsed} = nestd_ltx:parse_wal(Wal),
    ?assertEqual(PageSize, maps:get(page_size, Parsed)),
    ?assertEqual(true, maps:get(header_checksum_ok, Parsed)),
    Frames = maps:get(frames, Parsed),
    ?assertEqual(10, length(Frames)),
    [begin F = lists:nth(I, Frames),
           ?assertEqual(I, maps:get(pgno, F)),
           ?assertEqual(true, maps:get(checksum_ok, F)),
           ?assertEqual(binary:copy(<<I>>, PageSize),
                        maps:get(page, F))
     end || I <- lists:seq(1, 10)],
    ?assertEqual(5, maps:get(commit, lists:nth(5, Frames))),
    ?assertEqual(0, maps:get(commit, lists:nth(4, Frames))),
    %% Corrupt frame page: checksum_ok false, frame still reported.
    CorruptWal = flip_byte(Wal, 32 + 24 + 100),
    {ok, CorruptParsed} = nestd_ltx:parse_wal(CorruptWal),
    ?assertEqual(false, maps:get(checksum_ok,
                                 hd(maps:get(frames, CorruptParsed)))),
    %% Bad magic / truncated: typed {error, bad_wal}, never crash
    %% (src bug fix).
    ?assertEqual({error, bad_wal},
                 nestd_ltx:parse_wal(binary:copy(<<"X">>, 200))),
    ?assertEqual({error, bad_wal}, nestd_ltx:parse_wal(<<>>)),
    ?assertEqual({error, bad_wal}, nestd_ltx:parse_wal(<<"short">>)),
    ?assertEqual({error, bad_wal}, nestd_ltx:parse_wal(not_binary)),
    %% Header-only WAL: zero frames.
    {ok, HdrOnly} = nestd_ltx:parse_wal(
                      <<Header24/binary, C1:32, C2:32>>),
    ?assertEqual([], maps:get(frames, HdrOnly)),
    ok.

snap_large() ->
    Sizes = [0, 1, 100, 65535, 65536, 65537, 200000],
    [begin Data = rand_bin(N),
           ?assertEqual({ok, Data},
                        nestd_snap:unpack_binary(
                          nestd_snap:pack_binary(Data)))
     end || N <- Sizes],
    %% 3 MiB compressible + 1 MiB random.
    BigText = binary:copy(<<"nestd-snapshot-payload-">>, 130000),
    ?assertEqual({ok, BigText},
                 nestd_snap:unpack_binary(
                   nestd_snap:pack_binary(BigText))),
    Packed = nestd_snap:pack_binary(BigText),
    ?assert(byte_size(Packed) < byte_size(BigText) div 10),
    BigRand = rand_bin(1048576),
    ?assertEqual({ok, BigRand},
                 nestd_snap:unpack_binary(
                   nestd_snap:pack_binary(BigRand))),
    %% File pack/unpack.
    Dir = get(sepd_dir),
    In = filename:join(Dir, "snap-in.bin"),
    SnapF = filename:join(Dir, "snap-packed.bin"),
    Out = filename:join(Dir, "snap-out.bin"),
    ok = file:write_file(In, BigRand),
    ok = nestd_snap:pack_file(In, SnapF),
    ok = nestd_snap:unpack_file(SnapF, Out),
    ?assertEqual({ok, BigRand}, file:read_file(Out)),
    %% Corrupt: bad magic, truncated, flipped chunk byte.
    ?assertEqual({error, bad_snapshot},
                 nestd_snap:unpack_binary(<<"junk">>)),
    ?assertMatch({error, _},
                 nestd_snap:unpack_binary(
                   binary:part(Packed, 0, byte_size(Packed) div 2))),
    ?assertMatch({error, _},
                 nestd_snap:unpack_binary(flip_byte(Packed, 60))),
    %% Diff/delta: identical, changed chunk, grow, shrink, empty->big.
    Old = rand_bin(300000),
    Same = nestd_snap:diff(Old, Old),
    ?assertEqual([], maps:get(changed, Same)),
    ?assertEqual([], maps:get(added, Same)),
    ?assertEqual({ok, Old},
                 nestd_snap:apply_delta(Old, nestd_snap:delta(Old, Old))),
    Changed = flip_byte(Old, 70000),
    D1 = nestd_snap:diff(Old, Changed),
    ?assertEqual([1], maps:get(changed, D1)),
    ?assertEqual({ok, Changed},
                 nestd_snap:apply_delta(
                   Old, nestd_snap:delta(Old, Changed))),
    Grown = <<Old/binary, (rand_bin(150000))/binary>>,
    ?assertEqual({ok, Grown},
                 nestd_snap:apply_delta(Old, nestd_snap:delta(Old, Grown))),
    Shrunk = binary:part(Old, 0, 100000),
    D2 = nestd_snap:diff(Old, Shrunk),
    ?assert(maps:get(removed, D2) =/= []),
    ?assertEqual({ok, Shrunk},
                 nestd_snap:apply_delta(
                   Old, nestd_snap:delta(Old, Shrunk))),
    ?assertEqual({ok, BigRand},
                 nestd_snap:apply_delta(
                   <<>>, nestd_snap:delta(<<>>, BigRand))),
    ?assertEqual({ok, <<>>},
                 nestd_snap:apply_delta(
                   BigRand, nestd_snap:delta(BigRand, <<>>))),
    %% Delta is much smaller than full pack for a 1-chunk change.
    ?assert(byte_size(nestd_snap:delta(Old, Changed)) <
            byte_size(nestd_snap:pack_binary(Changed)) div 2),
    %% Corrupt delta / wrong base: typed errors, never crashes.
    Delta = nestd_snap:delta(Old, Changed),
    ?assertEqual({error, bad_delta},
                 nestd_snap:apply_delta(Old, <<"junk">>)),
    ?assertMatch({error, _},
                 nestd_snap:apply_delta(Old, flip_byte(Delta, 80))),
    ?assertMatch({error, _},
                 nestd_snap:apply_delta(flip_byte(Old, 10), Delta)),
    ?assertMatch({error, _},
                 nestd_snap:apply_delta(
                   Old, binary:part(Delta, 0, byte_size(Delta) div 2))),
    ok.

parquet_large() ->
    N = 10000,
    Ids = lists:seq(1, N),
    Scores = [I * 0.5 || I <- Ids],
    Names = [list_to_binary("user-" ++ integer_to_list(I))
             || I <- Ids],
    Opt = [case I rem 3 of 0 -> null; _ -> I * 7 end || I <- Ids],
    Blobs = [rand_bin(16) || _ <- lists:seq(1, 100)],
    Cols = [{<<"id">>, int64, required, Ids},
            {<<"score">>, double, required, Scores},
            {<<"name">>, utf8, required, Names},
            {<<"opt">>, int64, optional, Opt}],
    {ok, Bin} = nestd_parquet:encode(Cols),
    ?assertEqual(<<"PAR1">>, binary:part(Bin, 0, 4)),
    ?assertEqual(<<"PAR1">>,
                 binary:part(Bin, byte_size(Bin) - 4, 4)),
    {ok, Decoded} = nestd_parquet:decode(Bin),
    ?assertEqual(N, maps:get(num_rows, Decoded)),
    ?assertEqual(Cols, maps:get(columns, Decoded)),
    {ok, Footer} = nestd_parquet:footer(Bin),
    ?assert(is_map(Footer)),
    %% byte_array + optional utf8/double with nulls, unicode, extremes.
    Cols2 = [{<<"blob">>, byte_array, required, Blobs},
             {<<"note">>, utf8, optional,
              [case I rem 4 of 0 -> null;
                       _ -> <<"héllo-"/utf8,
                              (integer_to_binary(I))/binary>> end
               || I <- lists:seq(1, 100)]},
             {<<"ratio">>, double, optional,
              [case I rem 5 of 0 -> null; _ -> I / 3 end
               || I <- lists:seq(1, 100)]}],
    {ok, Bin2} = nestd_parquet:encode(Cols2),
    {ok, Dec2} = nestd_parquet:decode(Bin2),
    ?assertEqual(100, maps:get(num_rows, Dec2)),
    ?assertEqual(Cols2, maps:get(columns, Dec2)),
    Extremes = [{<<"v">>, int64, required,
                 [-9223372036854775808, 9223372036854775807, 0, -1, 1]},
                {<<"d">>, double, required,
                 [0.0, -1.5, 1.0e300, 3.141592653589793, 42.0]},
                {<<"s">>, utf8, required,
                 [<<>>, <<"a">>, binary:copy(<<"long">>, 2500),
                  <<"emoji-"/utf8, 16#1F600/utf8>>, <<"tab\tnewline\n">>]}],
    {ok, Bin3} = nestd_parquet:encode(Extremes),
    {ok, Dec3} = nestd_parquet:decode(Bin3),
    ?assertEqual(Extremes, maps:get(columns, Dec3)),
    %% Int input to double column comes back float; string names ok.
    {ok, Bin4} = nestd_parquet:encode(
                   [{"n", double, required, [1, 2, 3]}]),
    {ok, Dec4} = nestd_parquet:decode(Bin4),
    ?assertEqual([{<<"n">>, double, required, [1.0, 2.0, 3.0]}],
                 maps:get(columns, Dec4)),
    %% Many columns, single row, zero rows.
    ManyCols = [{list_to_binary("c" ++ integer_to_list(I)),
                 int64, required, [I]} || I <- lists:seq(1, 50)],
    {ok, Bin5} = nestd_parquet:encode(ManyCols),
    {ok, Dec5} = nestd_parquet:decode(Bin5),
    ?assertEqual(1, maps:get(num_rows, Dec5)),
    ?assertEqual(ManyCols, maps:get(columns, Dec5)),
    {ok, Bin6} = nestd_parquet:encode(
                   [{<<"id">>, int64, required, []},
                    {<<"name">>, utf8, optional, []}]),
    {ok, Dec6} = nestd_parquet:decode(Bin6),
    ?assertEqual(0, maps:get(num_rows, Dec6)),
    ?assertEqual([{<<"id">>, int64, required, []},
                  {<<"name">>, utf8, optional, []}],
                 maps:get(columns, Dec6)),
    %% File roundtrip.
    Path = filename:join(get(sepd_dir), "sepd.parquet"),
    ok = nestd_parquet:write_file(Path, Cols),
    {ok, FromFile} = nestd_parquet:read_file(Path),
    ?assertEqual(Cols, maps:get(columns, FromFile)),
    ?assertMatch({error, _},
                 nestd_parquet:read_file("/tmp/no-sepd.parquet")),
    %% Invalid columns: typed invalid_columns, never crash/partial.
    BadCols = [[], not_a_list,
               [{<<"x">>, bogus_type, required, [1]}],
               [{<<"x">>, int64, required, [null]}],
               [{<<"x">>, int64, required, [9223372036854775808]}],
               [{<<"x">>, int64, required, [1.5]}],
               [{<<"x">>, double, required, [<<"s">>]}],
               [{<<"x">>, utf8, required, [<<255, 254>>]}],
               [{<<"x">>, byte_array, required, ["string"]}],
               [{<<>>, int64, required, [1]}],
               [{<<"x">>, int64, sometimes, [1]}],
               [{<<"a">>, int64, required, [1, 2]},
                {<<"b">>, int64, required, [1]}],
               [not_a_column]],
    [?assertMatch({error, {invalid_columns, _}},
                  nestd_parquet:encode(C)) || C <- BadCols],
    %% Corrupt files: typed bad_parquet (page CRC catches flips).
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:decode(flip_byte(Bin, 100))),
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:decode(
                   binary:part(Bin, 0, byte_size(Bin) div 2))),
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:decode(<<"PAR1junkPAR1">>)),
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:decode(<<>>)),
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:decode(not_binary)),
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:footer(
                   flip_byte(Bin, byte_size(Bin) - 1))),
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:footer(
                   binary:part(Bin, 0, byte_size(Bin) div 2))),
    ok.
