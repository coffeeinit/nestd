-module(nestd_tests).
-export([run/0, logic/0, json/0, store_cas/0, cell_roundtrip/0, kv_ttl/0, queue_retry_dlq/0, workflow_steps/0, cron_fires/0, s3_signer/0, ltx_wal/0, snap_roundtrip/0, docker_absent_typed_error/0, agent_mock/0, http_routes/0]).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertMatch(P,A), (fun() -> case (A) of P -> ok; Other -> error({assertMatch, ?LINE, Other}) end end)()).

setup() ->
    Dir = "/tmp/nestd-test-" ++ os:getpid() ++ "-" ++ integer_to_list(erlang:system_time(microsecond)),
    application:load(nestd),
    application:set_env(nestd, store_dir, Dir, [{persistent, true}]),
    application:set_env(nestd, http_port, 0, [{persistent, true}]),
    application:set_env(nestd, ws_port, 0, [{persistent, true}]),
    application:set_env(nestd, data_auth, false, [{persistent,true}]),
    application:set_env(nestd, idle_ms, 500, [{persistent, true}]),
    {ok, _} = application:ensure_all_started(nestd),
    Dir.
cleanup(_) -> application:stop(nestd), ok.

run() ->
    Dir = setup(),
    Tests = [logic, json, store_cas, cell_roundtrip, kv_ttl, queue_retry_dlq,
             workflow_steps, cron_fires, s3_signer, ltx_wal, snap_roundtrip,
             docker_absent_typed_error, agent_mock, http_routes],
    Results = [begin io:format("test ~p ... ", [T]),
                     try ?MODULE:T(), io:format("ok~n"), ok
                     catch C:R:St -> io:format("FAIL ~p:~p ~p~n", [C,R,St]), fail end
               end || T <- Tests],
    cleanup(Dir),
    case lists:member(fail, Results) of
        true -> {error, failures};
        false -> io:format("all ~p tests passed~n", [length(Tests)]), ok
    end.

logic() ->
    S0 = nestd_logic:new(),
    {S1, _} = nestd_logic:handle(S0, {activate, node1}),
    ?assertEqual(restoring, maps:get(phase, S1)),
    {S2, _} = nestd_logic:handle(S1, {cas_result, ok, 7}),
    ?assertEqual(resident, maps:get(phase, S2)),
    ?assertEqual(7, maps:get(epoch, S2)),
    {S3, _} = nestd_logic:handle(S2, {message, m1}),
    {_, Effects} = nestd_logic:handle(S3, idle_timeout),
    ?assertEqual([], Effects), %% no hibernate with unproven output
    {S4, [{release_output, m1}]} = nestd_logic:handle(S3, {write_proven, m1}),
    {S5, _} = nestd_logic:handle(S4, idle_timeout),
    ?assertEqual(cleaning, maps:get(phase, S5)).

json() ->
    M = #{name => <<"cell">>, n => 42, ok => true, items => [1, <<"x">>, null]},
    ?assertEqual(#{<<"name">> => <<"cell">>, <<"n">> => 42, <<"ok">> => true,
                   <<"items">> => [1, <<"x">>, null]},
                 nestd_json:decode(nestd_json:encode(M))).

store_cas() ->
    ?assertEqual({ok, 1}, nestd_store:put_cas("cells/a/b/own.json", #{epoch => 1}, none)),
    ?assertEqual({error, conflict},
                 nestd_store:put_cas("cells/a/b/own.json", #{epoch => 2}, none)),
    ?assertEqual({ok, 2}, nestd_store:put_cas("cells/a/b/own.json", #{epoch => 2}, 1)).

cell_roundtrip() ->
    {ok, S1} = nestd_router:send("agent", "one", <<"hello">>),
    ?assertEqual(1, maps:get(count, S1)),
    {ok, S2} = nestd_router:get_state("agent", "one"),
    ?assertEqual([<<"hello">>], maps:get(messages, S2)),
    ?assert(lists:member({"agent", "one"}, nestd_router:list_resident())),
    timer:sleep(700), %% idle hibernate, state survives in store
    {ok, S3} = nestd_router:get_state("agent", "one"),
    ?assertEqual(1, maps:get(count, S3)).

kv_ttl() ->
    ok = nestd_kv:put("ns", "k", <<"v">>),
    ?assertEqual({ok, <<"v">>}, nestd_kv:get("ns", "k")),
    ok = nestd_kv:put("ns", "short", <<"x">>, 1),
    timer:sleep(1100),
    ?assertEqual(not_found, nestd_kv:get("ns", "short")).

queue_retry_dlq() ->
    {ok, Id} = nestd_queue:push("jobs", <<"task">>),
    {ok, Id, <<"task">>, T1} = nestd_queue:pull("jobs"),
    ok = nestd_queue:nack("jobs", Id, T1),
    {ok, Id, _, T2} = nestd_queue:pull("jobs"),
    ok = nestd_queue:nack("jobs", Id, T2),
    {ok, Id, _, T3} = nestd_queue:pull("jobs"),
    ok = nestd_queue:nack("jobs", Id, T3),
    ?assertEqual([{Id, <<"task">>}], nestd_queue:dlq("jobs")),
    ?assertEqual(empty, nestd_queue:pull("jobs")).

workflow_steps() ->
    ok = nestd_workflow:start(w1, [step_a, {sleep, 50}, step_b]),
    timer:sleep(20),
    ok = nestd_workflow:step_done(w1),
    timer:sleep(120),
    W = nestd_workflow:status(w1),
    ?assertEqual(running, maps:get(status, W)),
    ok = nestd_workflow:step_done(w1),
    timer:sleep(20),
    ?assertEqual(completed, maps:get(status, nestd_workflow:status(w1))).

cron_fires() ->
    ok = nestd_cron:add(c1, 100, "agent", "cronnest", <<"tick">>),
    timer:sleep(350),
    ok = nestd_cron:remove(c1),
    {ok, S} = nestd_router:get_state("agent", "cronnest"),
    ?assert(maps:get(count, S) >= 1).

s3_signer() ->
    %% AWS SigV4 documented test vector (iam ListUsers)
    Signed = nestd_s3:sign(
        #{method => "GET", host => "iam.amazonaws.com", path => "/",
          query => "Action=ListUsers&Version=2010-05-08",
          headers => [{"x-amz-date", "20150830T123600Z"},
                      {"content-type", "application/x-www-form-urlencoded; charset=utf-8"}],
          body => <<>>, access => "AKIDEXAMPLE",
          secret => "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
          region => "us-east-1", service => "iam",
          datetime => "20150830T123600Z"}),
    ?assertEqual("5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7",
                 maps:get(signature, Signed)).

wal_checksum(Bin, S1, S2) -> wal_checksum(Bin, S1, S2, true).
wal_checksum(<<>>, S1, S2, _) -> {S1 band 16#ffffffff, S2 band 16#ffffffff};
wal_checksum(<<X:32, Y:32, Rest/binary>>, S1, S2, BE) ->
    A = (S1 + X + S2) band 16#ffffffff,
    B = (S2 + Y + A) band 16#ffffffff,
    wal_checksum(Rest, A, B, BE).

ltx_wal() ->
    PageSize = 512,
    Page = binary:copy(<<7>>, PageSize),
    Header24 = <<16#377f0682:32, 3007000:32, PageSize:32, 0:32, 11:32, 22:32>>,
    {C1, C2} = wal_checksum(Header24, 0, 0),
    {H1, H2} = wal_checksum(<<1:32, 1:32>>, C1, C2),
    {F1, F2} = wal_checksum(Page, H1, H2),
    Wal = <<Header24/binary, C1:32, C2:32,
            1:32, 1:32, 11:32, 22:32, F1:32, F2:32, Page/binary>>,
    {ok, Parsed} = nestd_ltx:parse_wal(Wal),
    ?assertEqual(true, maps:get(header_checksum_ok, Parsed)),
    [Frame] = maps:get(frames, Parsed),
    ?assertEqual(true, maps:get(checksum_ok, Frame)),
    ?assertEqual(Page, maps:get(page, Frame)),
    Enc = nestd_ltx:encode_pages([{1, Page}, {2, <<1, 2, 3>>}]),
    {ok, Pages} = nestd_ltx:decode_pages(Enc),
    ?assertEqual([{1, Page}, {2, <<1, 2, 3>>}], Pages),
    ?assertEqual([{1, <<"new">>}, {2, <<"b">>}],
                 nestd_ltx:compact([[{1, <<"old">>}, {2, <<"b">>}],
                                      [{1, <<"new">>}]])).

snap_roundtrip() ->
    Data = binary:copy(<<"nestd-snapshot-">>, 10000),
    {ok, Data} = nestd_snap:unpack_binary(nestd_snap:pack_binary(Data)).


docker_absent_typed_error() ->
    ?assertMatch({error, {docker_unavailable, _}},
                 nestd_docker:ping(#{socket => "/tmp/no-docker-here.sock"})),
    ?assertEqual([docker, podman, fake], nestd_container:backends()),
    ?assertMatch({error, {unsupported_backend, bogus}},
                 nestd_container:validate_config(#{backend => bogus})).

agent_mock() ->
    {ok, Reply} = nestd_agent:run_turn(#{mode => mock, max_turns => 10},
                                         "agent", "mocky", <<"ping">>),
    ?assertEqual(<<"mock-reply: ping">>, Reply).

http_routes() ->
    {ok, _} = application:ensure_all_started(inets),
    {ok, {{_, 200, _}, _, Health}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/health"),
    ?assert(binary:match(iolist_to_binary(Health), <<"ok">>) =/= nomatch),
    {ok, {{_, 200, _}, _, _}} = httpc:request(post,
        {"http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/cell/agent/http1/message", [],
         "application/json", <<"{\"message\":\"hi\"}">>}, [], []),
    {ok, {{_, 200, _}, _, State}} =
        httpc:request("http://127.0.0.1:" ++ integer_to_list(nestd_http:port()) ++ "/cell/agent/http1/state"),
    ?assert(binary:match(iolist_to_binary(State), <<"hi">>) =/= nomatch).
