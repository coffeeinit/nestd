-module(nestd_v4c_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertMatch(P,A), (fun() -> case (A) of P -> ok; Other -> error({assertMatch, ?LINE, Other}) end end)()).
-define(assertNot(X), (fun() -> case (X) of false -> ok; Other -> error({assertNot, ?LINE, Other}) end end)()).

run() ->
    Dir = "/tmp/nestd-v4c-test-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    application:set_env(nestd, http_port, 0, [{persistent,true}]),
    application:set_env(nestd, ws_port, 0, [{persistent,true}]),
    application:set_env(nestd, idle_ms, 60000, [{persistent,true}]),
    application:set_env(nestd, cell_state_backend, term, [{persistent,true}]),
    {ok, _} = application:ensure_all_started(nestd),
    {ok, _} = application:ensure_all_started(inets),
    Tests = [cell_state_sqlite, peer_routing, peer_security,
             stored_term_security, bucket_store_cas,
             output_gate, queue_batch_visibility, workflow_signal,
             cron_expr, kv_pagination, sql_tx_index,
             objects_multipart_range, agent_streaming, container_config_gen,
             snap_diff_delta, config_strict, cli_subcommands,
             secret_rotation, dev_rebuild_hook, cell_hot_upgrade,
             ltx_levels, ws_frames,
             fake_container_sleep_wake_snapshot, agent_protocol_container,
             fault_injection_takeover, columnar_export,
             ubuntu_platform_gate],
    Results = [begin io:format("test ~p ... ",[T]),
        try ?MODULE:T(), io:format("ok~n"), ok
        catch C:R:St -> io:format("FAIL ~p:~p ~p~n",[C,R,St]), fail end
        end || T <- Tests],
    application:stop(nestd),
    case lists:member(fail,Results) of
        true -> {error,failures};
        false -> io:format("all ~p v4c tests passed~n",[length(Tests)]), ok end.

tmp(Name) ->
    "/tmp/nestd-v4c-" ++ Name ++ "-" ++ os:getpid() ++ "-" ++
    integer_to_list(erlang:unique_integer([positive])).

%% --- SQLite-backed cell state ---
cell_state_sqlite() ->
    Backend = nestd_cell_state:backend(),
    io:format("[backend=~p] ", [Backend]),
    Db = tmp("state") ++ ".db",
    State = #{count => 7, messages => [<<"a">>], inbox => []},
    ?assertEqual({ok, Backend}, nestd_cell_state:save(Db, "cells/a/1/state", State)),
    ?assertEqual({ok, State, Backend},
                 nestd_cell_state:load(Db, "cells/a/1/state")),
    ?assertEqual(not_found, nestd_cell_state:load(Db, "cells/a/2/state")),
    %% forced term fallback roundtrip
    ?assertEqual({ok, term},
                 nestd_cell_state:save(Db, "k", State, #{backend => term})),
    ?assertEqual({ok, State, term},
                 nestd_cell_state:load(Db, "k", #{backend => term})),
    case nestd_sqlite:available() of
        true ->
            ?assertEqual(sqlite, Backend),
            ?assert(filelib:is_regular(Db));
        false -> ?assertEqual(term, Backend)
    end,
    %% cell integration: sqlite backend option end to end
    application:set_env(nestd, cell_state_backend, sqlite),
    {ok, S1} = nestd_router:send("agent", "sqlnest", <<"hello">>),
    ?assertEqual(1, maps:get(count, S1)),
    {ok, _} = nestd_router:shed("agent", "sqlnest"),
    timer:sleep(100),
    DbFile = filename:join(nestd_store:dir(), "cell-state.db"),
    {ok, Stored, _B} = nestd_cell_state:load(DbFile, "cells/agent/sqlnest/state"),
    ?assertEqual(1, maps:get(count, Stored)),
    {ok, S2} = nestd_router:get_state("agent", "sqlnest"),
    ?assertEqual(1, maps:get(count, S2)),
    {ok, _} = nestd_router:shed("agent", "sqlnest"),
    application:set_env(nestd, cell_state_backend, term).

%% --- Cross-node peer routing ---
peer_routing() ->
    Secret = <<"peer-secret">>,
    Handler = fun({echo, X}) -> {echoed, X} end,
    {ok, PeerA, PortA} = nestd_peer:start_link(
                           #{port => 0, secret => Secret, handler => Handler}),
    {ok, PeerB, PortB} = nestd_peer:start_link(
                           #{port => 0, secret => Secret, handler => Handler}),
    ?assertEqual(PortA, nestd_peer:port(PeerA)),
    ?assertEqual({ok, {echoed, 1}},
                 nestd_peer:forward({"127.0.0.1", PortA}, Secret, {echo, 1})),
    ?assertEqual({ok, {echoed, 2}},
                 nestd_peer:forward({"127.0.0.1", PortB}, Secret, {echo, 2})),
    ?assertEqual({error, bad_signature},
                 nestd_peer:forward({"127.0.0.1", PortA}, <<"wrong">>, {echo, 3})),
    %% default handler routes a cell message on the peer
    {ok, PeerC, PortC} = nestd_peer:start_link(#{port => 0, secret => Secret}),
    {ok, NestState} = nestd_peer:forward_cell(
                        {"127.0.0.1", PortC}, Secret,
                        "default", "agent", "remote1", <<"hi-peer">>),
    ?assertEqual(1, maps:get(count, NestState)),
    nestd_peer:stop(PeerA), nestd_peer:stop(PeerB),
    nestd_peer:stop(PeerC).

%% --- Peer frame security: no decode before HMAC ---
peer_security() ->
    Secret = <<"peer-secret">>,
    Self = self(),
    Handler = fun(P) -> Self ! {peer_handler, P}, {echoed, P} end,
    {ok, Peer, Port} = nestd_peer:start_link(
                         #{port => 0, secret => Secret,
                           handler => Handler}),
    %% Unauthenticated compressed-ETF frame: rejected from the
    %% raw header, handler never runs, server stays up.
    Bomb = term_to_binary(binary:copy(<<"x">>, 100000),
                          [compressed]),
    {ok, S1} = gen_tcp:connect("127.0.0.1", Port,
                               [binary, {active, false}]),
    ok = gen_tcp:send(S1, <<(byte_size(Bomb)):32, Bomb/binary>>),
    {ok, <<ReplyLen:32>>} = gen_tcp:recv(S1, 4, 5000),
    {ok, _Reply} = gen_tcp:recv(S1, ReplyLen, 5000),
    gen_tcp:close(S1),
    receive {peer_handler, _} -> error(handler_ran_on_bomb)
    after 100 -> ok end,
    %% Validly signed frame whose Body is compressed ETF:
    %% signature passes, body still rejected without decode.
    Ts = erlang:system_time(second),
    Nonce = <<"sec-nonce-1">>,
    Sig = nestd_auth:sign(Secret, <<"POST">>, <<"/peer">>, Bomb,
                          Ts, Nonce),
    Frame = <<Ts:64/signed, (byte_size(Nonce)):16, Nonce/binary,
              Sig/binary, Bomb/binary>>,
    {ok, S2} = gen_tcp:connect("127.0.0.1", Port,
                               [binary, {active, false}]),
    ok = gen_tcp:send(S2, <<(byte_size(Frame)):32, Frame/binary>>),
    {ok, <<ReplyLen2:32>>} = gen_tcp:recv(S2, 4, 5000),
    {ok, _Reply2} = gen_tcp:recv(S2, ReplyLen2, 5000),
    gen_tcp:close(S2),
    receive {peer_handler, _} -> error(handler_ran_on_signed_bomb)
    after 100 -> ok end,
    %% Valid frame still round-trips; wrong secret rejected.
    ?assertEqual({ok, {echoed, {echo, 9}}},
                 nestd_peer:forward({"127.0.0.1", Port}, Secret,
                                    {echo, 9})),
    receive {peer_handler, {echo, 9}} -> ok
    after 1000 -> error(handler_not_ran) end,
    ?assertEqual({error, bad_signature},
                 nestd_peer:forward({"127.0.0.1", Port},
                                    <<"wrong">>, {echo, 10})),
    nestd_peer:stop(Peer).

%% --- Stored terms: [safe], no compressed, corrupt is explicit ---
stored_term_security() ->
    Db = tmp("secstate") ++ ".db",
    TermFile = Db ++ ".term",
    Bomb = term_to_binary(#{<<"k">> => binary:copy(<<"x">>, 100000)},
                          [compressed]),
    %% Compressed term file: load and save both refuse, file
    %% is not silently reset to an empty map.
    ok = filelib:ensure_dir(TermFile),
    ok = file:write_file(TermFile, Bomb),
    ?assertMatch({error, {corrupt_value, _}},
                 nestd_cell_state:load(Db, "k", #{backend => term})),
    ?assertMatch({error, {corrupt_value, _}},
                 nestd_cell_state:save(Db, "k", #{a => 1},
                                       #{backend => term})),
    ?assertEqual({ok, Bomb}, file:read_file(TermFile)),
    %% Garbage and unsafe (new-atom) terms are corrupt, not
    %% empty. Hand-built ETF map with an atom that does not
    %% exist in this VM: [safe] must refuse to create it.
    ok = file:write_file(TermFile, <<"garbage">>),
    ?assertMatch({error, {corrupt_value, _}},
                 nestd_cell_state:load(Db, "k", #{backend => term})),
    AtomName = <<"zz_sec_new_atom_",
                 (integer_to_binary(
                    erlang:unique_integer([positive])))/binary>>,
    NewAtomEtf = <<131, 116, 0, 0, 0, 1,
                   100, (byte_size(AtomName)):16, AtomName/binary,
                   97, 1>>,
    ok = file:write_file(TermFile, NewAtomEtf),
    ?assertMatch({error, {corrupt_value, _}},
                 nestd_cell_state:load(Db, "k", #{backend => term})),
    %% Non-map term file is corrupt too.
    ok = file:write_file(TermFile, term_to_binary([1, 2, 3])),
    ?assertMatch({error, {corrupt_value, _}},
                 nestd_cell_state:load(Db, "k", #{backend => term})),
    %% SQLite corrupt value: explicit error, never a crash or
    %% a silent fresh state.
    case nestd_sqlite:available() of
        true ->
            {ok, sqlite} = nestd_cell_state:save(
                             Db, "k", #{count => 1},
                             #{backend => sqlite}),
            {ok, _} = nestd_sqlite:exec_batch(
                        Db, ["UPDATE cell_state SET v='"
                             ++ binary_to_list(base64:encode(Bomb))
                             ++ "' WHERE k='k'"]),
            ?assertEqual({error, {corrupt_value, "k"}},
                         nestd_cell_state:load(
                           Db, "k", #{backend => sqlite})),
            {ok, _} = nestd_sqlite:exec_batch(
                        Db, ["UPDATE cell_state SET v='!!!' "
                             "WHERE k='k'"]),
            ?assertEqual({error, {corrupt_value, "k"}},
                         nestd_cell_state:load(
                           Db, "k", #{backend => sqlite}));
        false -> ok
    end,
    %% Bucket value replaced with compressed ETF out of band:
    %% get refuses it as corrupt.
    {FakePid, Port} = start_fake_s3(),
    Cfg = #{endpoint => "http://127.0.0.1:" ++ integer_to_list(Port),
            bucket => "nestd", access => "ak", secret => "sk",
            region => "us-east-1"},
    Key = "cells/agent/sec/own",
    {ok, _Etag} = nestd_bucket_store:claim(Cfg, Key,
                                           #{epoch => 1}, none),
    {ok, S} = gen_tcp:connect("127.0.0.1", Port,
                              [binary, {active, false}]),
    ok = gen_tcp:send(
           S, iolist_to_binary(
                ["PUT /nestd/", Key, " HTTP/1.1\r\nHost: x\r\n",
                 "Content-Length: ",
                 integer_to_binary(byte_size(Bomb)),
                 "\r\n\r\n", Bomb])),
    {ok, _Resp} = gen_tcp:recv(S, 0, 5000),
    gen_tcp:close(S),
    ?assertEqual({error, {corrupt_value, Key}},
                 nestd_bucket_store:get(Cfg, Key)),
    FakePid ! stop.

%% --- Bucket store CAS over fake S3 ---
bucket_store_cas() ->
    {FakePid, Port} = start_fake_s3(),
    Cfg = #{endpoint => "http://127.0.0.1:" ++ integer_to_list(Port),
            bucket => "nestd", access => "ak", secret => "sk",
            region => "us-east-1"},
    Key = "cells/agent/b1/own",
    {ok, Etag1} = nestd_bucket_store:claim(Cfg, Key, #{epoch => 1}, none),
    ?assert(is_list(Etag1)),
    ?assertEqual({error, conflict},
                 nestd_bucket_store:claim(Cfg, Key, #{epoch => 2}, none)),
    ?assertEqual({ok, Etag1, #{epoch => 1}},
                 nestd_bucket_store:get(Cfg, Key)),
    {ok, Etag2} = nestd_bucket_store:claim(Cfg, Key, #{epoch => 2},
                                             {etag, Etag1}),
    ?assert(Etag2 =/= Etag1),
    ?assertEqual({error, conflict},
                 nestd_bucket_store:claim(Cfg, Key, #{epoch => 3},
                                            {etag, Etag1})),
    ?assertEqual({ok, conditional_writes_honoured},
                 nestd_bucket_store:diagnose(Cfg)),
    ok = nestd_bucket_store:delete(Cfg, Key),
    ?assertEqual(not_found, nestd_bucket_store:get(Cfg, Key)),
    FakePid ! stop.

%% Minimal fake S3: conditional PUT (412), GET, HEAD, DELETE.
start_fake_s3() ->
    Parent = self(),
    Pid = spawn(fun() ->
        {ok, Listen} = gen_tcp:listen(0, [binary, {active,false},
                                          {reuseaddr,true}, {packet,raw}]),
        {ok, Port} = inet:port(Listen),
        Parent ! {fake_s3_port, self(), Port},
        fake_s3_loop(Listen, #{})
    end),
    receive {fake_s3_port, Pid, Port} -> {Pid, Port}
    after 5000 -> error(fake_s3_start_timeout) end.

fake_s3_loop(Listen, Objects) ->
    receive stop -> gen_tcp:close(Listen), ok
    after 0 ->
        case gen_tcp:accept(Listen, 200) of
            {ok, Sock} ->
                Objects2 = fake_s3_conn(Sock, Objects),
                fake_s3_loop(Listen, Objects2);
            {error, timeout} -> fake_s3_loop(Listen, Objects);
            {error, _} -> ok
        end
    end.

fake_s3_conn(Sock, Objects) ->
    case recv_http(Sock, <<>>) of
        {ok, Method, Path, Headers, Body} ->
            Key = fake_s3_key(Path),
            {Code, RespHeaders, RespBody, Objects2} =
                fake_s3_handle(Method, Key, Headers, Body, Objects),
            Resp = ["HTTP/1.1 ", integer_to_list(Code), " X\r\n",
                    [["ETag: ", E, "\r\n"] || E <- RespHeaders],
                    "Content-Length: ", integer_to_list(byte_size(RespBody)),
                    "\r\nConnection: close\r\n\r\n", RespBody],
            gen_tcp:send(Sock, Resp),
            gen_tcp:close(Sock),
            Objects2;
        _ -> gen_tcp:close(Sock), Objects
    end.

fake_s3_key(Path) ->
    case string:split(Path, "/", all) of
        ["" , _Bucket | Rest] -> string:join(Rest, "/");
        _ -> Path
    end.

fake_s3_handle("PUT", Key, Headers, Body, Objects) ->
    Existing = maps:get(Key, Objects, none),
    IfNone = proplists:get_value("if-none-match", Headers),
    IfMatch = proplists:get_value("if-match", Headers),
    Conflict = (IfNone =:= "*" andalso Existing =/= none) orelse
               (IfMatch =/= undefined andalso
                (Existing =:= none orelse element(1, Existing) =/= IfMatch)),
    case Conflict of
        true -> {412, [], <<>>, Objects};
        false ->
            Etag = "\"" ++ hex_list(crypto:hash(md5, Body)) ++ "\"",
            {200, [Etag], <<>>, Objects#{Key => {Etag, Body}}}
    end;
fake_s3_handle("GET", Key, _H, _B, Objects) ->
    case maps:get(Key, Objects, none) of
        none -> {404, [], <<>>, Objects};
        {Etag, Body} -> {200, [Etag], Body, Objects}
    end;
fake_s3_handle("HEAD", Key, _H, _B, Objects) ->
    case maps:get(Key, Objects, none) of
        none -> {404, [], <<>>, Objects};
        {Etag, _Body} -> {200, [Etag], <<>>, Objects}
    end;
fake_s3_handle("DELETE", Key, _H, _B, Objects) ->
    {204, [], <<>>, maps:remove(Key, Objects)};
fake_s3_handle(_, _, _, _, Objects) -> {405, [], <<>>, Objects}.

recv_http(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Rest] ->
            Lines = binary:split(Head, <<"\r\n">>, [global]),
            [Req | HeaderLines] = Lines,
            [Method, Path, _] = [binary_to_list(X)
                                 || X <- binary:split(Req, <<" ">>, [global])],
            Headers = [{string:lowercase(string:trim(binary_to_list(K))),
                        string:trim(binary_to_list(V))}
                       || H <- HeaderLines,
                          [K, V] <- [binary:split(H, <<":">>)]],
            Len = list_to_integer(
                    proplists:get_value("content-length", Headers, "0")),
            case recv_exact(Sock, Rest, Len) of
                {ok, Body} -> {ok, Method, Path, Headers, Body};
                E -> E
            end;
        _ ->
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, D} -> recv_http(Sock, <<Acc/binary, D/binary>>);
                E -> E
            end
    end.

recv_exact(_Sock, Acc, Len) when byte_size(Acc) >= Len ->
    {ok, binary:part(Acc, 0, Len)};
recv_exact(Sock, Acc, Len) ->
    case gen_tcp:recv(Sock, 0, 5000) of
        {ok, D} -> recv_exact(Sock, <<Acc/binary, D/binary>>, Len);
        E -> E
    end.

hex_list(Bin) ->
    lists:flatten([io_lib:format("~2.16.0b", [X]) || <<X>> <= Bin]).

%% --- Output gate ---
output_gate() ->
    {ok, Gate} = nestd_gate:start_link(),
    TestPid = self(),
    {ok, Ref} = nestd_gate:submit(Gate, reply1, fun() ->
        TestPid ! {durability_waiting, self()},
        receive go -> ok end
    end),
    Worker = receive {durability_waiting, W} -> W
             after 2000 -> error(no_worker) end,
    ?assertEqual(1, nestd_gate:pending(Gate)),
    receive {gate_released, Ref, _} -> error(released_early)
    after 100 -> ok end,
    Worker ! go,
    receive {gate_released, Ref, reply1} -> ok
    after 2000 -> error(not_released) end,
    ?assertEqual(0, nestd_gate:pending(Gate)),
    {ok, Ref2} = nestd_gate:submit(Gate, reply2,
                                     fun() -> {error, bucket_down} end),
    receive {gate_failed, Ref2, bucket_down} -> ok
    after 2000 -> error(not_failed) end,
    receive {gate_released, Ref2, _} -> error(released_on_failure)
    after 100 -> ok end,
    ?assertEqual({ok, r}, nestd_gate:release_after(fun() -> ok end, r)),
    ?assertEqual({error, nope},
                 nestd_gate:release_after(fun() -> {error, nope} end, r)),
    nestd_gate:stop(Gate).

%% --- Queue batch + visibility ---
queue_batch_visibility() ->
    Q = "q4c",
    {ok, Id1} = nestd_queue:push(Q, <<"a">>),
    {ok, Id2} = nestd_queue:push(Q, <<"b">>),
    {ok, _Id3} = nestd_queue:push(Q, <<"c">>),
    {ok, Batch} = nestd_queue:pull_batch(Q, 2, 60),
    ?assertEqual([{Id1, <<"a">>}, {Id2, <<"b">>}],
                 [{I, B} || {I, B, _T} <- Batch]),
    ?assertEqual(#{ready => 1, inflight => 2, dlq => 0},
                 nestd_queue:depth(Q)),
    timer:sleep(100),
    {ok, Batch2} = nestd_queue:pull_batch(Q, 10, 30000),
    ?assertEqual([Id1, Id2, _Id3],
                 lists:sort([I || {I, _, _} <- Batch2])),
    ok = nestd_queue:ack_batch(Q, [{I, T} || {I, _, T} <- Batch2]),
    ?assertEqual(empty, nestd_queue:pull(Q)),
    %% visibility expiry exhausts attempts -> DLQ
    {ok, Poison} = nestd_queue:push("q4c-poison", <<"x">>),
    [begin {ok, Poison, <<"x">>, _PT} = nestd_queue:pull("q4c-poison", 30),
           timer:sleep(50) end || _ <- lists:seq(1, 3)],
    ?assertEqual([{Poison, <<"x">>}], nestd_queue:dlq("q4c-poison")).

%% --- Workflow signal/event wait ---
workflow_signal() ->
    ok = nestd_workflow:start(wf4c1, [step_a, {wait_event, approved}, step_b]),
    ?assertEqual({ok, buffered},
                 nestd_workflow:signal(wf4c1, approved, <<"yes">>)),
    ok = nestd_workflow:step_done(wf4c1),
    timer:sleep(50),
    W1 = nestd_workflow:status(wf4c1),
    ?assert(lists:member({event, approved, <<"yes">>}, maps:get(done, W1))),
    ?assertEqual([step_b], maps:get(steps, W1)),
    ok = nestd_workflow:step_done(wf4c1),
    timer:sleep(50),
    ?assertEqual(completed, maps:get(status, nestd_workflow:status(wf4c1))),
    %% waiting then signal
    ok = nestd_workflow:start(wf4c2, [{wait_event, go}]),
    timer:sleep(50),
    ?assertEqual(waiting, maps:get(status, nestd_workflow:status(wf4c2))),
    ?assertEqual({error, waiting_for_event}, nestd_workflow:step_done(wf4c2)),
    ok = nestd_workflow:signal(wf4c2, go, 42),
    timer:sleep(50),
    ?assertEqual(completed, maps:get(status, nestd_workflow:status(wf4c2))),
    %% wait with timeout
    ok = nestd_workflow:start(wf4c3, [{wait_event, never, 60}, after_step]),
    timer:sleep(150),
    W3 = nestd_workflow:status(wf4c3),
    ?assert(lists:member({event_timeout, never}, maps:get(done, W3))),
    ok = nestd_workflow:step_done(wf4c3),
    timer:sleep(50),
    ?assertEqual(completed, maps:get(status, nestd_workflow:status(wf4c3))),
    ?assertEqual({error, unknown}, nestd_workflow:signal(nope, x, y)).

%% --- Cron expression ---
cron_expr() ->
    {ok, P} = nestd_cron_expr:parse("*/15 9-17 * * MON-FRI"),
    ?assertEqual([0, 15, 30, 45], maps:get(minute, P)),
    ?assert(nestd_cron_expr:matches(P, {{2026,12,22},{10,15,0}})),
    ?assertNot(nestd_cron_expr:matches(P, {{2026,12,22},{10,16,0}})),
    %% next weekday 09:30 after Friday 2026-12-25 10:00 -> Monday 28th
    ?assertEqual({ok, {{2026,12,28},{9,30,0}}},
                 nestd_cron_expr:next_after("30 9 * * MON-FRI",
                                              {{2026,12,25},{10,0,0}})),
    %% Feb 29
    ?assertEqual({ok, {{2028,2,29},{0,0,0}}},
                 nestd_cron_expr:next_after("0 0 29 2 *",
                                              {{2027,3,1},{0,0,0}})),
    %% dom/dow OR semantics: 1st of month OR Monday
    ?assert(nestd_cron_expr:matches("0 0 1 * MON", {{2026,12,7},{0,0,0}})),
    ?assert(nestd_cron_expr:matches("0 0 1 * MON", {{2026,12,1},{0,0,0}})),
    ?assertNot(nestd_cron_expr:matches("0 0 1 * MON", {{2026,12,8},{0,0,0}})),
    {ok, Jan} = nestd_cron_expr:parse("0 0 * JAN *"),
    ?assertEqual([1], maps:get(month, Jan)),
    ?assertMatch({error, _}, nestd_cron_expr:parse("61 * * * *")),
    ?assertMatch({error, _}, nestd_cron_expr:parse("* * * *")),
    ?assertMatch({error, _}, nestd_cron_expr:parse("*/0 * * * *")),
    ?assertMatch({error, _}, nestd_cron_expr:parse("0 0 * * FUNDAY")),
    %% cron server integration: every-minute expr fires once
    ok = nestd_cron:add_expr(cron4c, "* * * * *", "agent", "cronnest",
                               <<"tick">>),
    timer:sleep(400),
    {ok, CronState} = nestd_router:get_state("agent", "cronnest"),
    ?assert(maps:get(count, CronState) >= 1),
    ok = nestd_cron:remove(cron4c),
    ?assertMatch({error, _},
                 nestd_cron:add_expr(bad, "nope", "a", "b", <<"x">>)).

%% --- KV pagination ---
kv_pagination() ->
    [ok = nestd_kv:put("page", "k" ++ integer_to_list(N), N)
     || N <- lists:seq(1, 5)],
    ?assertEqual({ok, ["k1", "k2"], "k2"}, nestd_kv:list_page("page", none, 2)),
    ?assertEqual({ok, ["k3", "k4"], "k4"}, nestd_kv:list_page("page", "k2", 2)),
    ?assertEqual({ok, ["k5"], none}, nestd_kv:list_page("page", "k4", 2)),
    ?assertEqual({ok, ["k1", "k2", "k3"], "k3"},
                 nestd_kv:list_page("page", #{limit => 3})).

%% --- SQL transaction + index ---
sql_tx_index() ->
    Db = "db4c",
    ok = nestd_sql:create_table(Db, "users"),
    ok = nestd_sql:create_index(Db, "users", <<"email">>, #{unique => true}),
    {ok, 1} = nestd_sql:insert(Db, "users",
        #{<<"name">> => <<"jana">>, <<"email">> => <<"j@x">>, <<"role">> => <<"admin">>}),
    ?assertMatch({error, {unique_violation, <<"email">>, _}},
                 nestd_sql:insert(Db, "users",
                     #{<<"name">> => <<"dup">>, <<"email">> => <<"j@x">>})),
    ok = nestd_sql:create_index(Db, "users", <<"role">>),
    ?assertEqual([{"users", <<"email">>}, {"users", <<"role">>}],
                 nestd_sql:indexes(Db)),
    {ok, [Admin]} = nestd_sql:select(Db, "users", #{<<"role">> => <<"admin">>}),
    ?assertEqual(<<"jana">>, maps:get(<<"name">>, Admin)),
    %% rollback leaves no trace
    ?assertEqual({error, {rollback, nope}},
                 nestd_sql:transaction(Db, fun() ->
                     {ok, _} = nestd_sql:insert(Db, "users",
                         #{<<"name">> => <<"ghost">>, <<"email">> => <<"g@x">>}),
                     {rollback, nope}
                 end)),
    {ok, Rows1} = nestd_sql:select(Db, "users"),
    ?assertEqual(1, length(Rows1)),
    %% commit applies all
    {ok, done} = nestd_sql:transaction(Db, fun() ->
        {ok, _} = nestd_sql:insert(Db, "users",
            #{<<"name">> => <<"bob">>, <<"email">> => <<"b@x">>, <<"role">> => <<"user">>}),
        done
    end),
    {ok, Rows2} = nestd_sql:select(Db, "users"),
    ?assertEqual(2, length(Rows2)),
    %% transaction_ops aborts atomically on error op
    ?assertMatch({error, unknown_table},
                 nestd_sql:transaction_ops(Db,
                     [{insert, "users", #{<<"name">> => <<"eve">>,
                                           <<"email">> => <<"e@x">>}},
                      {insert, "missing", #{}}])),
    {ok, Rows3} = nestd_sql:select(Db, "users"),
    ?assertEqual(2, length(Rows3)),
    %% index stays correct after delete
    {ok, 1} = nestd_sql:delete(Db, "users", #{<<"role">> => <<"admin">>}),
    ?assertEqual({ok, []},
                 nestd_sql:select(Db, "users", #{<<"role">> => <<"admin">>})).

%% --- Objects multipart + range ---
objects_multipart_range() ->
    ok = nestd_objects:put("b4c", "doc.txt", <<"hello world">>),
    ?assertEqual({ok, <<"hello">>, #{start => 0, 'end' => 4, size => 11}},
                 nestd_objects:get_range("b4c", "doc.txt", {0, 4})),
    {ok, <<"world">>, _} = nestd_objects:get_range("b4c", "doc.txt", {6, open}),
    {ok, <<"world">>, _} = nestd_objects:get_range("b4c", "doc.txt", {suffix, 5}),
    {ok, <<"world">>, #{'end' := 10}} =
        nestd_objects:get_range("b4c", "doc.txt", {6, 999}),
    ?assertEqual({error, invalid_range},
                 nestd_objects:get_range("b4c", "doc.txt", {100, open})),
    ?assertEqual(not_found,
                 nestd_objects:get_range("b4c", "nope", {0, 1})),
    {ok, UploadId} = nestd_objects:create_multipart("b4c", "big.bin"),
    {ok, E2} = nestd_objects:upload_part("b4c", "big.bin", UploadId, 2, <<"world">>),
    {ok, E1} = nestd_objects:upload_part("b4c", "big.bin", UploadId, 1, <<"hello ">>),
    ?assertEqual({ok, [{1, E1}, {2, E2}]},
                 nestd_objects:list_parts("b4c", "big.bin", UploadId)),
    ?assertMatch({error, {etag_mismatch, 1}},
                 nestd_objects:complete_multipart(
                   "b4c", "big.bin", UploadId, [{1, <<"bad">>}, {2, E2}])),
    {ok, #{size := 11, parts := 2}} =
        nestd_objects:complete_multipart(
          "b4c", "big.bin", UploadId, [{1, E1}, {2, E2}]),
    ?assertEqual({ok, <<"hello world">>}, nestd_objects:get("b4c", "big.bin")),
    Listed = nestd_objects:list("b4c"),
    ?assert(lists:member("big.bin", Listed)),
    ?assertNot(lists:any(fun(K) -> lists:prefix(".multipart/", K) end, Listed)),
    ?assertEqual({error, unknown_upload},
                 nestd_objects:upload_part("b4c", "x", "no-such", 1, <<"y">>)).

%% --- Agent streaming ---
agent_streaming() ->
    TestPid = self(),
    Callback = fun(Event) -> TestPid ! {cb, Event} end,
    {ok, Reply} = nestd_agent:run_turn_stream(
                    #{mode => mock, max_turns => 10, chunk_size => 4},
                    "agent", "stream1", <<"hi">>, Callback),
    ?assertEqual(<<"mock-reply: hi">>, Reply),
    Events = collect_cb([]),
    Chunks = [C || {chunk, C} <- Events],
    ?assert(length(Chunks) > 1),
    ?assertEqual(Reply, iolist_to_binary(Chunks)),
    ?assertEqual({done, Reply}, lists:last(Events)),
    %% SSE delta parsing (live stream format)
    Sse = <<"data: {\"choices\":[{\"delta\":{\"content\":\"hel\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\n",
            "data: [DONE]\n\npartial">>,
    ?assertEqual({[<<"hel">>, <<"lo">>], <<"partial">>},
                 nestd_agent:parse_sse(Sse)).

collect_cb(Acc) ->
    receive {cb, Event} -> collect_cb(Acc ++ [Event])
    after 100 -> Acc end.

%% --- Docker container config ---

%% --- Docker container config validation ---
container_config_gen() ->
    ?assertEqual(ok, nestd_container:validate_config(
                       #{backend => docker, vcpu => 2, mem_mib => 1024})),
    ?assertEqual(ok, nestd_container:validate_config(#{backend => podman})),
    ?assertEqual(ok, nestd_container:validate_config(#{backend => fake})),
    ?assertMatch({error, {unsupported_backend, bogus}},
                 nestd_container:validate_config(#{backend => bogus})),
    ?assertMatch({error, {invalid_config, _}},
                 nestd_container:validate_config(#{vcpu => 0})),
    Rules = nestd_container:firewall_rules(#{allow => [<<"151.101.0.223:443">>]}),
    Text = iolist_to_binary(lists:join(<<"
">>, Rules)),
    ?assert(binary:match(Text, <<"policy drop">>) =/= nomatch).

snap_diff_delta() ->
    Chunk = fun(B) -> binary:copy(B, 65536) end,
    Old = <<(Chunk(<<"x">>))/binary, (binary:copy(<<"y">>, 100))/binary>>,
    New = <<(Chunk(<<"x">>))/binary, (binary:copy(<<"z">>, 100))/binary,
            (binary:copy(<<"w">>, 50))/binary>>,
    %% New second chunk is 150 bytes in one chunk; use 3-chunk variant
    New3 = <<(Chunk(<<"x">>))/binary, (Chunk(<<"z">>))/binary,
             (binary:copy(<<"w">>, 50))/binary>>,
    D = nestd_snap:diff(Old, New3),
    ?assertEqual([1], maps:get(changed, D)),
    ?assertEqual([2], maps:get(added, D)),
    ?assertEqual([0], maps:get(unchanged, D)),
    ?assertEqual([], maps:get(removed, D)),
    Delta = nestd_snap:delta(Old, New3),
    ?assertEqual({ok, New3}, nestd_snap:apply_delta(Old, Delta)),
    ?assert(byte_size(Delta) < byte_size(New3)),
    WrongOld = <<(Chunk(<<"q">>))/binary, (binary:copy(<<"y">>, 100))/binary>>,
    ?assertEqual({error, delta_mismatch},
                 nestd_snap:apply_delta(WrongOld, Delta)),
    ?assertEqual({ok, New}, nestd_snap:apply_delta(Old, nestd_snap:delta(Old, New))),
    ?assertEqual({error, bad_delta}, nestd_snap:apply_delta(Old, <<"junk">>)).

%% --- Config strict validation ---
config_strict() ->
    Path = tmp("cfg") ++ ".yml",
    ok = file:write_file(Path, <<"http_port: 8787\nstore_dir: data\nbogus_key: 1\n">>),
    ?assertEqual({error, {unknown_keys, ["bogus_key"]}},
                 nestd_config:load_strict(Path)),
    {ok, Cfg} = nestd_config:load_strict(Path, ["bogus_key"]),
    ?assertEqual("8787", nestd_config:get(Cfg, "http_port", none)),
    ?assertEqual(ok, nestd_config:validate(#{"http_port" => "1"})),
    ?assert(lists:member("http_port", nestd_config:known_keys())),
    %% non-strict load still works (backward compat)
    ?assertEqual("1", maps:get("bogus_key", nestd_config:load(Path))).

%% --- CLI subcommands ---
cli_subcommands() ->
    ?assertEqual({ok, {deploy, "/tmp/bundle"}}, nestd_cli:parse(["deploy", "/tmp/bundle"])),
    ?assertEqual({ok, deploy_current}, nestd_cli:parse(["deploy", "current"])),
    ?assertEqual({ok, {kv_put, "ns", "k", "v"}}, nestd_cli:parse(["kv", "put", "ns", "k", "v"])),
    ?assertEqual({ok, {queue_ack, "q", 3}}, nestd_cli:parse(["queue", "ack", "q", "3"])),
    ?assertEqual({ok, {sql_select, "db", "t"}}, nestd_cli:parse(["sql", "select", "db", "t"])),
    ?assertEqual({ok, {object_get, "b", "k"}}, nestd_cli:parse(["object", "get", "b", "k"])),
    ?assertEqual({ok, {backup, "f.snap"}}, nestd_cli:parse(["backup", "f.snap"])),
    ?assertMatch({error, {usage, _}}, nestd_cli:parse(["frobnicate"])),
    Help = nestd_cli:help(),
    [?assert(string:find(Help, Word) =/= nomatch)
     || Word <- ["deploy", "kv", "queue", "sql", "object", "backup"]],
    %% dispatch roundtrips
    {ok, ok} = nestd_cli:dispatch(["kv", "put", "cli", "k1", "v1"]),
    ?assertEqual({ok, <<"v1">>}, nestd_cli:dispatch(["kv", "get", "cli", "k1"])),
    {ok, {Keys, none}} = nestd_cli:dispatch(["kv", "list", "cli"]),
    ?assert(lists:member("k1", Keys)),
    {ok, QId} = nestd_cli:dispatch(["queue", "push", "cliq", "job1"]),
    {ok, {QId, <<"job1">>, QTok}} =
        nestd_cli:dispatch(["queue", "pull", "cliq"]),
    {ok, ok} = nestd_cli:dispatch(["queue", "ack", "cliq",
                                   integer_to_list(QId),
                                   binary_to_list(QTok)]),
    {ok, ok} = nestd_cli:dispatch(["sql", "create-table", "clidb", "t"]),
    {ok, 1} = nestd_cli:dispatch(["sql", "insert", "clidb", "t", "{\"name\":\"jana\"}"]),
    {ok, [Row]} = nestd_cli:dispatch(["sql", "select", "clidb", "t"]),
    ?assertEqual(<<"jana">>, maps:get(<<"name">>, Row)),
    {ok, Tables} = nestd_cli:dispatch(["sql", "tables", "clidb"]),
    ?assert(lists:member("t", Tables)),
    {ok, ok} = nestd_cli:dispatch(["object", "put", "clib", "a.txt", "hello"]),
    ?assertEqual({ok, <<"hello">>}, nestd_cli:dispatch(["object", "get", "clib", "a.txt"])),
    {ok, ObjList} = nestd_cli:dispatch(["object", "list", "clib"]),
    ?assert(lists:member("a.txt", ObjList)),
    {ok, ok} = nestd_cli:dispatch(["object", "delete", "clib", "a.txt"]),
    %% deploy + backup
    Bundle = tmp("bundle"),
    ok = filelib:ensure_dir(filename:join(Bundle, "x")),
    ok = file:write_file(filename:join(Bundle, "nestd.yml"), <<"http_port: 8787\n">>),
    {ok, Gen} = nestd_cli:dispatch(["deploy", Bundle]),
    ?assert(is_integer(Gen) andalso Gen >= 1),
    {ok, Current} = nestd_cli:dispatch(["deploy", "current"]),
    ?assertEqual(Gen, maps:get(generation, Current)),
    BackupFile = tmp("backup") ++ ".nsnap",
    {ok, #{files := FileCount}} = nestd_cli:dispatch(["backup", BackupFile]),
    ?assert(FileCount > 0),
    RestoreDir = tmp("restore"),
    {ok, #{files := Restored}} =
        nestd_cli:dispatch(["backup", "restore", BackupFile, RestoreDir]),
    ?assert(Restored > 0).

%% --- Secret rotation ---
secret_rotation() ->
    application:set_env(nestd, secret_store_key, <<"test-key-material">>),
    {ok, 1} = nestd_secrets:put("api_key", <<"topsecret-1">>),
    ?assertEqual({ok, <<"topsecret-1">>, 1}, nestd_secrets:get("api_key")),
    {ok, 2} = nestd_secrets:rotate("api_key", <<"topsecret-2">>),
    ?assertEqual({ok, <<"topsecret-2">>, 2}, nestd_secrets:get("api_key")),
    ?assertEqual({ok, <<"topsecret-1">>, 1},
                 nestd_secrets:get_previous("api_key")),
    ?assertEqual(current, nestd_secrets:verify("api_key", <<"topsecret-2">>)),
    ?assertEqual(previous, nestd_secrets:verify("api_key", <<"topsecret-1">>)),
    ?assertEqual(invalid, nestd_secrets:verify("api_key", <<"wrong">>)),
    ?assertEqual(not_found, nestd_secrets:verify("nope", <<"x">>)),
    Listed = nestd_secrets:list(),
    ?assert(lists:member({"api_key", 2, true}, Listed)),
    %% encrypted at rest: plaintext not in the store file
    {ok, Raw} = file:read_file(filename:join(nestd_store:dir(),
                                             "secrets/state")),
    ?assertEqual(nomatch, binary:match(Raw, <<"topsecret">>)),
    ok = nestd_secrets:expire_previous("api_key"),
    ?assertEqual(invalid, nestd_secrets:verify("api_key", <<"topsecret-1">>)),
    ok = nestd_secrets:delete("api_key"),
    ?assertEqual(not_found, nestd_secrets:get("api_key")),
    application:unset_env(nestd, secret_store_key).

%% --- Dev rebuild hook ---
dev_rebuild_hook() ->
    F = tmp("watch") ++ ".txt",
    ok = file:write_file(F, <<"1">>),
    TestPid = self(),
    W = nestd_dev:watch_rebuild([F],
            fun(Changed) -> {built, Changed} end, TestPid),
    timer:sleep(200),
    ok = file:write_file(F, <<"222">>),
    receive {rebuild_ok, [F], {built, [F]}} -> ok
    after 3000 -> error(no_rebuild) end,
    nestd_dev:stop(W),
    W2 = nestd_dev:watch_rebuild([F],
             fun(_) -> {error, compile_failed} end, TestPid),
    nestd_dev:rebuild_now(W2),
    receive {rebuild_failed, _, compile_failed} -> ok
    after 3000 -> error(no_rebuild_failure) end,
    nestd_dev:stop(W2).

%% --- Hot upgrade code_change ---
cell_hot_upgrade() ->
    OldData = #{app => "default", class => "agent", id => "old1",
                state => #{count => 5, messages => [<<"m">>]}},
    {ok, resident, Migrated} =
        nestd_cell:code_change("0.2", resident, OldData, []),
    ?assertEqual(2, maps:get(version, Migrated)),
    ?assertEqual([], maps:get(inbox, maps:get(state, Migrated))),
    ?assertEqual(5, maps:get(count, maps:get(state, Migrated))),
    %% live sys:change_code on a resident cell
    {ok, Pid} = nestd_cell:start_link("agent", "hot1"),
    {ok, S1} = nestd_cell:message(Pid, <<"before">>),
    ?assertEqual(1, maps:get(count, S1)),
    ok = sys:suspend(Pid),
    ok = sys:change_code(Pid, nestd_cell, "0.2", []),
    ok = sys:resume(Pid),
    {ok, S2} = nestd_cell:message(Pid, <<"after">>),
    ?assertEqual(2, maps:get(count, S2)),
    nestd_cell:shed(Pid),
    timer:sleep(50).

%% --- LTX compaction levels ---
ltx_levels() ->
    L0 = [[{1, <<"old">>}, {2, <<"b">>}],
          [{1, <<"new">>}, {3, <<>>}]],
    L1 = [{2, <<"b1">>}, {3, <<"c">>}],
    {NewL1, []} = nestd_ltx:promote(L0, L1),
    %% latest wins; {3,<<>>} tombstone removes page 3
    ?assertEqual([{1, <<"new">>}, {2, <<"b">>}], NewL1),
    ?assertEqual([{0, [{1, <<"new">>}, {2, <<"b">>}]},
                  {1, [{2, <<"b1">>}, {3, <<"c">>}]}],
                 nestd_ltx:compact_levels([{0, L0}, {1, [L1]}])),
    Encoded = nestd_ltx:encode_level(1, NewL1),
    ?assertEqual({ok, 1, NewL1}, nestd_ltx:decode_level(Encoded)),
    ?assertEqual({error, bad_level_file}, nestd_ltx:decode_level(<<"junk">>)),
    %% legacy compact unchanged (no tombstone semantics)
    ?assertEqual([{1, <<"new">>}],
                 nestd_ltx:compact([[{1, <<"old">>}], [{1, <<"new">>}]])).

%% --- WebSocket frames: ping/pong/close/binary/fragment ---
ws_frames() ->
    %% unit frame helpers
    {ok, 9, <<"hi">>, <<>>} = nestd_ws:decode_frame(nestd_ws:ping_frame(<<"hi">>)),
    {ok, 10, <<"hi">>, <<>>} = nestd_ws:decode_frame(nestd_ws:pong_frame(<<"hi">>)),
    {ok, 8, <<3,232>>, <<>>} = nestd_ws:decode_frame(nestd_ws:close_frame(<<3,232>>)),
    {ok, 2, <<1,2,3>>, <<>>} = nestd_ws:decode_frame(nestd_ws:binary_frame(<<1,2,3>>)),
    {ok, #{fin := true, op := 1, payload := <<"x">>}, <<>>} =
        nestd_ws:decode_frame2(nestd_ws:text_frame(<<"x">>)),
    %% live socket
    Port = nestd_ws:port(),
    {ok, Sock} = gen_tcp:connect("127.0.0.1", Port,
                                 [binary, {active,false}, {packet,raw}], 5000),
    Key = base64:encode(<<1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16>>),
    ok = gen_tcp:send(Sock,
        ["GET /ws/agent/ws4c HTTP/1.1\r\nHost: 127.0.0.1\r\n"
         "Upgrade: websocket\r\nConnection: Upgrade\r\n"
         "Sec-WebSocket-Key: ", Key, "\r\nSec-WebSocket-Version: 13\r\n\r\n"]),
    {Head, Rest} = recv_head(Sock, <<>>),
    ?assert(binary:match(Head, <<"101">>) =/= nomatch),
    put(ws_buf, Rest),
    %% binary frame wakes cell, binary reply
    ok = gen_tcp:send(Sock, masked_frame(2, <<9,8,7>>, true)),
    {2, BinReply} = recv_ws_frame(Sock),
    ?assert(binary:match(BinReply, <<"count">>) =/= nomatch),
    %% fragmented text
    ok = gen_tcp:send(Sock, masked_frame(1, <<"hel">>, false)),
    ok = gen_tcp:send(Sock, masked_frame(0, <<"lo">>, true)),
    {1, TextReply} = recv_ws_frame(Sock),
    ?assert(binary:match(TextReply, <<"count">>) =/= nomatch),
    %% ping -> pong with same payload
    ok = gen_tcp:send(Sock, masked_frame(9, <<"pingdata">>, true)),
    ?assertEqual({10, <<"pingdata">>}, recv_ws_frame(Sock)),
    %% close -> close echo
    ok = gen_tcp:send(Sock, masked_frame(8, <<3,232>>, true)),
    ?assertEqual({8, <<3,232>>}, recv_ws_frame(Sock)),
    gen_tcp:close(Sock).

recv_head(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Rest] -> {Head, Rest};
        _ -> {ok, D} = gen_tcp:recv(Sock, 0, 5000),
             recv_head(Sock, <<Acc/binary, D/binary>>)
    end.

recv_ws_frame(Sock) ->
    Buf = get(ws_buf),
    case nestd_ws:decode_frame(Buf) of
        {ok, Op, Payload, Rest} -> put(ws_buf, Rest), {Op, Payload};
        incomplete ->
            {ok, D} = gen_tcp:recv(Sock, 0, 5000),
            put(ws_buf, <<Buf/binary, D/binary>>),
            recv_ws_frame(Sock)
    end.

masked_frame(Op, Payload, Fin) ->
    Mask = <<1,2,3,4>>,
    Masked = << <<(B bxor binary:at(Mask, I rem 4))>>
                || {I, B} <- lists:enumerate(0, binary_to_list(Payload)) >>,
    FinBit = case Fin of true -> 16#80; false -> 0 end,
    <<(FinBit bor Op), (16#80 bor byte_size(Payload)), Mask/binary,
      Masked/binary>>.

%% --- Fake container sleep/wake/snapshot ---

%% --- Fake container backend: sleep/wake/pause/snapshot/restore ---
fake_container_sleep_wake_snapshot() ->
    Name = "fakebox" ++ integer_to_list(erlang:unique_integer([positive])),
    Cfg = #{backend => fake, class => Name, image => "alpine:latest",
            ports => [{18080, 8080}]},
    ?assertEqual({ok, Name}, nestd_container:start(Name, Cfg)),
    {ok, Status} = nestd_container:status(Name),
    ?assertEqual(fake, maps:get(backend, Status)),
    ?assertEqual({ok, [8080]}, nestd_container:ports(Name)),
    {ok, Out} = nestd_container:exec(Name, "echo state-42 > state.txt; cat state.txt"),
    ?assert(binary:match(Out, <<"state-42">>) =/= nomatch),
    ok = nestd_container:file_put(Name, "dir/a.txt", <<"file-body">>),
    ?assertEqual({ok, <<"file-body">>}, nestd_container:file_get(Name, "dir/a.txt")),
    %% snapshot then mutate then restore: state-42 preserved
    {ok, Image} = nestd_container:snapshot(Name),
    ?assertEqual("nestd-snapshot:" ++ Name, Image),
    {ok, _} = nestd_container:exec(Name, "echo changed > state.txt"),
    ok = nestd_container:restore_snapshot(Name),
    ?assertEqual({ok, <<"state-42
">>}, nestd_container:file_get(Name, "state.txt")),
    %% sleep = pause, exec refused typed, wake = unpause
    ?assertEqual(ok, nestd_container:sleep(Name)),
    {ok, Sleeping} = nestd_container:status(Name),
    ?assertEqual(sleeping, maps:get(state, Sleeping)),
    ?assertMatch({error, {not_running, sleeping}},
                 nestd_container:exec(Name, "echo x")),
    ?assertEqual(ok, nestd_container:wake(Name)),
    ?assertEqual(ok, nestd_container:pause(Name)),
    ?assertEqual(ok, nestd_container:unpause(Name)),
    ?assertEqual(ok, nestd_container:stop(Name)),
    ?assertEqual(ok, nestd_container:wake(Name)),
    ok = nestd_container:destroy(Name),
    ?assertEqual({error, not_found}, nestd_container:status(Name)).


%% --- In-container agent protocol over TCP + fake container ---
agent_protocol_container() ->
    Root = tmp("agentroot"),
    {ok, Guest, GuestPort} = nestd_guest:start_server(#{root => Root}),
    Addr = {"127.0.0.1", GuestPort},
    {ok, EchoPid, EchoPort} = nestd_guest:start_echo(),
    Name = "agentbox" ++ integer_to_list(erlang:unique_integer([positive])),
    Cfg = #{backend => fake, class => Name},
    ?assertEqual({ok, Name}, nestd_container:start(Name, Cfg)),
    case os:find_executable("sh") of
        false -> ok;
        _ ->
            {ok, Out} = nestd_container:exec(Name, "echo hello-agent"),
            ?assert(binary:match(Out, <<"hello-agent">>) =/= nomatch),
            {ok, #{exit := 0, output := GOut}} =
                nestd_guest:exec(Addr, "echo hello-guest"),
            ?assert(binary:match(GOut, <<"hello-guest">>) =/= nomatch),
            {ok, #{exit := Exit}} = nestd_guest:exec(Addr, "exit 3"),
            ?assertEqual(3, Exit)
    end,
    ?assertEqual(ok, nestd_container:file_put(Name, "dir/a.txt", <<"file-body">>)),
    ?assertEqual({ok, <<"file-body">>}, nestd_container:file_get(Name, "dir/a.txt")),
    ?assertMatch({error, {guest_error, _}}, nestd_guest:file_get(Addr, "../escape")),
    ok = nestd_guest:file_put(Addr, "dir/b.txt", <<"b">>),
    {ok, Entries} = nestd_guest:file_list(Addr, "dir"),
    ?assert(lists:member(<<"b.txt">>, Entries)),
    {ok, GuestPorts} = nestd_guest:ports(Addr),
    ?assert(lists:member(EchoPort, GuestPorts)),
    ok = nestd_container:expose_port(Name, EchoPort, 0),
    ?assertEqual({ok, [EchoPort]}, nestd_container:ports(Name)),
    %% forward through agent to echo service
    {ok, Proxy, HostPort} = nestd_guest:forward(Addr, EchoPort, 0),
    {ok, Client} = gen_tcp:connect("127.0.0.1", HostPort,
                                   [binary, {active, false}], 5000),
    ok = gen_tcp:send(Client, <<"ping-forward">>),
    ?assertEqual({ok, <<"ping-forward">>}, gen_tcp:recv(Client, 12, 5000)),
    gen_tcp:close(Client),
    nestd_guest:stop_forward(Proxy),
    ok = nestd_container:destroy(Name),
    {ok, Dead} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, DeadPort} = inet:port(Dead),
    gen_tcp:close(Dead),
    ?assertMatch({error, {guest_unavailable, _}},
                 nestd_guest:exec({"127.0.0.1", DeadPort}, "echo x")),
    nestd_guest:stop_server(Guest),
    exit(EchoPid, shutdown).

fault_injection_takeover() ->
    {ok, Report} = nestd_sim:fault_injection(),
    ?assertEqual(true, maps:get(acked_present, Report)),
    ?assertEqual(true, maps:get(unacked_lost, Report)),
    ?assertEqual(true, maps:get(exactly_one_owner, Report)),
    ?assertEqual(2, maps:get(epoch_after_takeover, Report)),
    ?assertMatch({error, {owned_by, _, 2}},
                 maps:get(reclaim_by_dead_node, Report)),
    [?assert(lists:member(V, maps:get(stored, Report)))
     || V <- maps:get(acked, Report)],
    ?assertNot(lists:member(unacked_value, maps:get(stored, Report))).

%% --- Slice C: nestd columnar export (not Parquet) ---
columnar_export() ->
    Metrics = [#{name => <<"cpu">>, value => 1, timestamp_ns => 100,
                 type => gauge, unit => <<"pct">>},
               #{name => <<"cpu">>, value => 2.5, timestamp_ns => 100,
                 type => gauge, unit => <<"pct">>},
               #{name => <<"mem">>, value => 3, timestamp_ns => 200,
                 type => counter, unit => <<"bytes">>}],
    Bin = nestd_otlp:columnar_encode(Metrics),
    ?assertEqual(<<"NCL1">>, binary:part(Bin, 0, 4)),
    {ok, Rows} = nestd_otlp:columnar_decode(Bin),
    ?assertEqual([#{name => <<"cpu">>, timestamp_ns => 100, value => 1.0,
                    type => <<"gauge">>, unit => <<"pct">>},
                  #{name => <<"cpu">>, timestamp_ns => 100, value => 2.5,
                    type => <<"gauge">>, unit => <<"pct">>},
                  #{name => <<"mem">>, timestamp_ns => 200, value => 3.0,
                    type => <<"counter">>, unit => <<"bytes">>}],
                 Rows),
    %% file roundtrip + empty
    Path = tmp("metrics") ++ ".ncl",
    ?assertEqual(ok, nestd_otlp:columnar_write(Path, Metrics)),
    ?assertEqual({ok, Rows}, nestd_otlp:columnar_read(Path)),
    ?assertEqual({ok, []},
                 nestd_otlp:columnar_decode(
                   nestd_otlp:columnar_encode([]))),
    %% generic typed columns: dict strings, RLE ints/bools, floats
    Cols = [{<<"s">>, string, [<<"a">>, <<"a">>, <<"b">>, <<"b">>]},
            {<<"i">>, int, [7, 7, 7, -2]},
            {<<"f">>, float, [1.5, 2.5, 3.5, 4.5]},
            {<<"b">>, bool, [true, true, false, false]}],
    {ok, #{rows := 4, columns := Decoded}} =
        nestd_otlp:columnar_decode_columns(
          nestd_otlp:columnar_encode_columns(Cols)),
    ?assertEqual(Cols, Decoded),
    %% dictionary+RLE actually compresses repeated series
    Many = [#{name => <<"cpu">>, value => I, timestamp_ns => 100,
              type => gauge, unit => <<"pct">>}
            || I <- lists:seq(1, 100)],
    ?assert(byte_size(nestd_otlp:columnar_encode(Many)) < 100 * 20),
    %% corrupt input: typed errors
    ?assertEqual({error, bad_columnar_crc},
                 nestd_otlp:columnar_decode(<<Bin/binary, 1>>)),
    ?assertEqual({error, bad_columnar_crc},
                 nestd_otlp:columnar_decode(<<"junkjunkjunkjunk">>)),
    JunkBody = <<"XXXX", 1, 0:32/big, 0:16/big, "padpad">>,
    ?assertEqual({error, bad_columnar},
                 nestd_otlp:columnar_decode(
                   <<JunkBody/binary,
                     (erlang:crc32(JunkBody)):32/big>>)),
    ?assertMatch({error, {columnar_read_failed, _}},
                 nestd_otlp:columnar_read(tmp("missing") ++ ".ncl")).

%% --- Slice C: platform gate (typed) ---

%% --- Ubuntu-only platform gate ---
ubuntu_platform_gate() ->
    ?assertEqual({unix, linux}, os:type()),
    {ok, OsRelease} = file:read_file("/etc/os-release"),
    ?assert(binary:match(OsRelease, <<"Ubuntu">>) =/= nomatch),
    Info = nestd_telemetry:observer_info(),
    ?assert(is_binary(maps:get(otp_release, Info))),
    ?assert(maps:get(process_count, Info) > 0).

