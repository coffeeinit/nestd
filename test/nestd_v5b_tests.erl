%% v0.5 slice B: live multi-node fault injection on localhost
%% (2 real Erlang peer nodes, SIGKILL owner, survivor takeover)
%% + store_backend=bucket wiring (ownership CAS and output-gate
%% proof over a fake S3 honouring conditional writes).
%%
%% run() -> ok | {skip, [{Test, Reason}]} | {error, failures}
%% A distribution-unavailable skip is typed and is NOT a pass:
%% run() returns {skip, _}, never ok, in that case.
-module(nestd_v5b_tests).
-compile(export_all).
-define(assertEqual(E, A),
        (fun() -> case (A) =:= (E) of
                      true -> ok;
                      false -> error({assertEqual, ?LINE, E, A})
                  end end)()).
-define(assert(X),
        (fun() -> case (X) of
                      true -> ok;
                      Other -> error({assert, ?LINE, Other})
                  end end)()).

%% assert backend is bucket without binding the whole cfg
-define(assertMatchBucketBackend(),
        (fun() -> case nestd_fleet:backend() of
                      {bucket, _} -> ok;
                      Other -> error({assertBucketBackend, ?LINE, Other})
                  end end)()).

run() ->
    Dir = "/tmp/nestd-v5b-test-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    application:set_env(nestd, store_dir, Dir, [{persistent, true}]),
    application:set_env(nestd, store_backend, local,
                        [{persistent, true}]),
    Tests = [bucket_backend_config_and_gate,
             live_multi_node_fault_injection],
    Results = [begin
                   io:format("test ~p ... ", [T]),
                   try ?MODULE:T() of
                       ok -> io:format("ok~n"), {T, ok};
                       {skip, Reason} ->
                           io:format("SKIP ~p~n", [Reason]),
                           {T, {skip, Reason}}
                   catch C:R:St ->
                       io:format("FAIL ~p:~p ~p~n", [C, R, St]),
                       {T, fail}
                   end
               end || T <- Tests],
    Skips = [{T, R} || {T, {skip, R}} <- Results],
    Fails = [T || {T, fail} <- Results],
    application:set_env(nestd, store_backend, local,
                        [{persistent, true}]),
    if Fails =/= [] -> {error, failures};
       Skips =/= [] -> {skip, Skips};
       true ->
           io:format("all ~p v5b tests passed~n", [length(Tests)]),
           ok
    end.

%% --- bucket backend: config path, ownership CAS, gate proof -----
bucket_backend_config_and_gate() ->
    {Fake, Port} = start_fake_s3(),
    Endpoint = "http://127.0.0.1:" ++ integer_to_list(Port),
    try bucket_backend_body(Endpoint)
    after
        Fake ! stop,
        application:set_env(nestd, store_backend, local,
                            [{persistent, true}])
    end.

bucket_backend_body(Endpoint) ->
    %% Config file path: strict load accepts store_backend, and
    %% apply_config installs the bucket backend from it.
    Yml = "/tmp/nestd-v5b-" ++ os:getpid() ++ ".yml",
    ok = file:write_file(
           Yml, ["store_backend: bucket\n",
                 "bucket_endpoint: ", Endpoint, "\n",
                 "bucket: nestd\n",
                 "bucket_access: ak\n",
                 "bucket_secret: sk\n"]),
    {ok, Loaded} = nestd_config:load_strict(Yml),
    ?assertEqual({ok, {bucket, #{endpoint => Endpoint,
                                  bucket => "nestd", access => "ak",
                                  secret => "sk",
                                  region => "us-east-1"}}},
                 nestd_config:store_backend_config(Loaded)),
    {ok, {bucket, _}} = nestd_fleet:apply_config(Loaded),
    ?assertMatchBucketBackend(),
    %% Bad configs are typed errors and change nothing.
    ?assertEqual({error, {invalid_store_backend, "tape"}},
                 nestd_fleet:apply_config(
                   #{"store_backend" => "tape"})),
    ?assertEqual({error, {missing_bucket_config,
                           ["bucket_access", "bucket_secret"]}},
                 nestd_fleet:apply_config(
                   #{"store_backend" => "bucket",
                     "bucket_endpoint" => Endpoint,
                     "bucket" => "nestd"})),
    ?assertMatchBucketBackend(),
    %% Backend diagnose: full conditional-write probe on fake S3.
    ?assertEqual({ok, conditional_writes_honoured},
                 nestd_fleet:diagnose_backend()),
    %% Node lease over bucket CAS.
    NodeA = "bucket-node-a", NodeB = "bucket-node-b",
    {ok, LeaseVer1} = nestd_fleet:acquire_lease(NodeA, 10000),
    ?assert(is_list(LeaseVer1)),
    {ok, LeaseVer2} = nestd_fleet:renew_lease(NodeA, 10000),
    ?assert(LeaseVer2 =/= LeaseVer1),
    %% Ownership CAS: exactly one winner in a concurrent race,
    %% loser is told the owner; sequential steal also refused.
    Class = "agent", Id = "bucket-cell",
    Race = concurrent_bucket_claims(Class, "bucket-race",
                                    [NodeA, NodeB]),
    Winners = [N || {N, {ok, 1}} <- Race],
    ?assertEqual(1, length(Winners)),
    [RaceWinner] = Winners,
    LoserResults = [R || {_N, R} <- Race, R =/= {ok, 1}],
    ?assertEqual([{error, {owned_by, RaceWinner, 1}}], LoserResults),
    ?assertEqual({ok, 1}, nestd_fleet:claim_cell(Class, Id, NodeA)),
    ?assertEqual({error, {owned_by, NodeA, 1}},
                 nestd_fleet:claim_cell(Class, Id, NodeB)),
    %% Gate-proven write epoch 1: proof + ownership re-read are
    %% bucket GETs; reply released only after both pass.
    application:set_env(nestd, node_id, NodeA, [{persistent, true}]),
    Data1 = #{count => 1},
    ?assertEqual({ok, ack1},
                 nestd_fleet:write_state_proven(Class, Id, 1, Data1,
                                                ack1)),
    ?assertEqual({ok, 1, Data1},
                 nestd_fleet:read_state_guarded(Class, Id)),
    %% Takeover epoch 2 over bucket CAS; stale writer fenced.
    {ok, _} = nestd_fleet:force_expire_cell(Class, Id),
    ?assertEqual({ok, 2}, nestd_fleet:claim_cell(Class, Id, NodeB)),
    ?assertEqual({error, {stale_epoch, 1, 2}},
                 nestd_fleet:write_state_guarded(
                   Class, Id, 1, #{count => 666})),
    ?assertEqual({error, {stale_epoch, 1, 2}},
                 nestd_fleet:write_state_proven(
                   Class, Id, 1, #{count => 666}, never_released)),
    application:set_env(nestd, node_id, NodeB, [{persistent, true}]),
    Data2 = #{count => 2},
    ?assertEqual({ok, ack2},
                 nestd_fleet:write_state_proven(Class, Id, 2, Data2,
                                                ack2)),
    {ok, OwnerRec} = nestd_fleet:owner(Class, Id),
    ?assertEqual(NodeB, maps:get(node, OwnerRec)),
    ?assertEqual(2, maps:get(epoch, OwnerRec)),
    %% Async gate with bucket proof opts: current epoch releases,
    %% stale epoch and wrong-data proof fail without releasing.
    {ok, Gate} = nestd_gate:start_link(),
    {ok, Ref1} = nestd_gate:submit_proven(
                   Gate, released,
                   nestd_fleet:gate_opts(Class, Id, 2, Data2)),
    receive {gate_released, Ref1, released} -> ok
    after 5000 -> error(gate_release_timeout) end,
    {ok, Ref2} = nestd_gate:submit_proven(
                   Gate, never,
                   nestd_fleet:gate_opts(Class, Id, 1, Data1)),
    receive {gate_failed, Ref2, {stale_epoch, 1, 2}} -> ok
    after 5000 -> error(gate_stale_timeout) end,
    {ok, Ref3} = nestd_gate:submit_proven(
                   Gate, never,
                   nestd_fleet:gate_opts(Class, Id, 2, #{count => 99})),
    receive {gate_failed, Ref3, {proof_failed, {state_mismatch, Data2}}} -> ok
    after 5000 -> error(gate_proof_timeout) end,
    ?assertEqual(0, nestd_gate:pending(Gate)),
    ok = nestd_gate:stop(Gate),
    %% Back to local through the same config path.
    ?assertEqual({ok, local},
                 nestd_fleet:apply_config(
                   #{"store_backend" => "local"})),
    ?assertEqual(local, nestd_fleet:backend()),
    ?assertEqual({ok, local_cas_honoured},
                 nestd_fleet:diagnose_backend()),
    ok = file:delete(Yml),
    ok.

concurrent_bucket_claims(Class, Id, Nodes) ->
    Parent = self(),
    [spawn(fun() ->
               Parent ! {bucket_claim, N,
                         nestd_fleet:claim_cell(Class, Id, N)}
           end) || N <- Nodes],
    [receive {bucket_claim, N, R} -> {N, R}
     after 10000 -> error(bucket_claim_timeout)
     end || _ <- Nodes].

%% --- live multi-node fault injection ------------------------------
live_multi_node_fault_injection() ->
    Dir = "/tmp/nestd-v5b-live-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    Result = nestd_cluster:run_live_scenario(#{store_dir => Dir}),
    case Result of
        {skip, {distribution_unavailable, _} = Reason} ->
            io:format("[typed skip, not a pass] ", []),
            {skip, Reason};
        {error, Reason} ->
            error({live_scenario_failed, Reason});
        {ok, Ev} ->
            io:format("[live ~p owner=~p killed_pid=~p "
                      "survivor=~p epoch ~p->~p takeover_ms=~p] ",
                      [maps:get(transport, Ev),
                       maps:get(owner_node, Ev),
                       maps:get(killed_os_pid, Ev),
                       maps:get(survivor_node, Ev),
                       maps:get(epoch_before, Ev),
                       maps:get(epoch_after, Ev),
                       maps:get(takeover_wait_ms, Ev)]),
            ?assertEqual(1, maps:get(epoch_before, Ev)),
            ?assertEqual(2, maps:get(epoch_after, Ev)),
            ?assert(maps:get(owner_os_pid, Ev) =/=
                    maps:get(survivor_os_pid, Ev)),
            ?assertEqual(maps:get(owner_os_pid, Ev),
                         maps:get(killed_os_pid, Ev)),
            ?assertEqual([<<"m1">>, <<"m2">>, <<"m3">>],
                         maps:get(messages_after_takeover, Ev)),
            ?assertEqual({error, {stale_epoch, 1, 2}},
                         maps:get(stale_write_result, Ev)),
            {error, {owned_by, SurvivorId, 2}} =
                maps:get(competitor_result, Ev),
            ?assertEqual(maps:get(survivor_id, Ev), SurvivorId),
            %% Both peers cleaned up: owner killed, survivor
            %% stopped by scenario cleanup.
            ?assertEqual(pang,
                         net_adm:ping(maps:get(owner_node, Ev))),
            ?assertEqual(pang,
                         net_adm:ping(maps:get(survivor_node, Ev))),
            %% Acked state still inspectable in the shared store.
            application:set_env(nestd, store_dir, Dir,
                                [{persistent, true}]),
            {ok, OwnerRec} = nestd_fleet:owner(maps:get(class, Ev),
                                               maps:get(id, Ev)),
            ?assertEqual(SurvivorId, maps:get(node, OwnerRec)),
            ?assertEqual(2, maps:get(epoch, OwnerRec)),
            ?assertEqual({ok, 2, #{acked => [<<"m1">>, <<"m2">>,
                                              <<"m3">>]}},
                         nestd_fleet:read_state_guarded(
                           maps:get(class, Ev), maps:get(id, Ev))),
            _ = (catch file:del_dir_r(Dir)),
            ok
    end.

%% --- fake S3 honouring If-Match / If-None-Match -------------------
%% ETags change on every write; signed requests only.
start_fake_s3() ->
    Parent = self(),
    Pid = spawn(fun() ->
        {ok, Listen} = gen_tcp:listen(0, [binary, {active, false},
                                          {reuseaddr, true},
                                          {packet, raw}]),
        {ok, Port} = inet:port(Listen),
        Parent ! {fake_s3_v5b_port, self(), Port},
        fake_s3_loop(Listen, #{}, 0)
    end),
    receive {fake_s3_v5b_port, Pid, Port} -> {Pid, Port}
    after 5000 -> error(fake_s3_start_timeout) end.

fake_s3_loop(Listen, Objects, Seq) ->
    receive stop -> gen_tcp:close(Listen), ok
    after 0 ->
        case gen_tcp:accept(Listen, 200) of
            {ok, Sock} ->
                {Objects2, Seq2} = fake_s3_conn(Sock, Objects, Seq),
                fake_s3_loop(Listen, Objects2, Seq2);
            {error, timeout} -> fake_s3_loop(Listen, Objects, Seq);
            {error, _} -> ok
        end
    end.

fake_s3_conn(Sock, Objects, Seq) ->
    Result = case recv_http(Sock, <<>>) of
        {ok, Method, Path, Headers, Body} ->
            Key = fake_s3_key(Path),
            {Code, ETag, RespBody, Objects2, Seq2} =
                fake_s3_handle(Method, Key, Headers, Body,
                               Objects, Seq),
            ETagHdr = case ETag of
                          none -> [];
                          _ -> ["ETag: ", ETag, "\r\n"]
                      end,
            Resp = ["HTTP/1.1 ", integer_to_list(Code), " X\r\n",
                    ETagHdr,
                    "Content-Length: ",
                    integer_to_list(byte_size(RespBody)),
                    "\r\nConnection: close\r\n\r\n", RespBody],
            gen_tcp:send(Sock, Resp),
            {Objects2, Seq2};
        _ -> {Objects, Seq}
    end,
    gen_tcp:close(Sock),
    Result.

fake_s3_key(Path) ->
    case string:split(Path, "/", all) of
        ["", _Bucket | Rest] -> string:join(Rest, "/");
        _ -> Path
    end.

fake_s3_handle(Method, Key, Headers, Body, Objects, Seq) ->
    case maps:is_key("authorization", Headers) of
        false -> {403, none, <<>>, Objects, Seq};
        true -> fake_s3_op(Method, Key, Headers, Body, Objects, Seq)
    end.

fake_s3_op("PUT", Key, Headers, Body, Objects, Seq) ->
    Existing = maps:get(Key, Objects, none),
    Conflict = (maps:get("if-none-match", Headers, none) =:= "*" andalso
                Existing =/= none) orelse
               (case maps:get("if-match", Headers, none) of
                    none -> false;
                    Wanted -> Existing =:= none orelse
                              element(1, Existing) =/= Wanted
                end),
    case Conflict of
        true -> {412, none, <<>>, Objects, Seq};
        false ->
            Seq2 = Seq + 1,
            ETag = "\"v" ++ integer_to_list(Seq2) ++ "-" ++
                   fake_s3_md5(Body) ++ "\"",
            {200, ETag, <<>>, Objects#{Key => {ETag, Body}}, Seq2}
    end;
fake_s3_op("GET", Key, _Headers, _Body, Objects, Seq) ->
    case maps:get(Key, Objects, none) of
        none -> {404, none, <<>>, Objects, Seq};
        {ETag, Body} -> {200, ETag, Body, Objects, Seq}
    end;
fake_s3_op("HEAD", Key, _Headers, _Body, Objects, Seq) ->
    case maps:get(Key, Objects, none) of
        none -> {404, none, <<>>, Objects, Seq};
        {ETag, _Stored} -> {200, ETag, <<>>, Objects, Seq}
    end;
fake_s3_op("DELETE", Key, _Headers, _Body, Objects, Seq) ->
    {204, none, <<>>, maps:remove(Key, Objects), Seq};
fake_s3_op(_Method, _Key, _Headers, _Body, Objects, Seq) ->
    {405, none, <<>>, Objects, Seq}.

fake_s3_md5(Body) ->
    lists:flatten([io_lib:format("~2.16.0b", [B])
                   || <<B>> <= crypto:hash(md5, Body)]).

recv_http(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, BodySoFar] ->
            [Line | HeaderLines] = binary:split(Head, <<"\r\n">>,
                                                [global]),
            [Method, Path | _] = binary:split(Line, <<" ">>, [global]),
            Headers = maps:from_list(
                        [begin
                             [K, V] = binary:split(HL, <<": ">>),
                             {string:lowercase(binary_to_list(K)),
                              binary_to_list(V)}
                         end || HL <- HeaderLines, HL =/= <<>>]),
            Len = list_to_integer(
                    maps:get("content-length", Headers, "0")),
            case recv_http_body(Sock, BodySoFar, Len) of
                {ok, Body} ->
                    {ok, binary_to_list(Method), binary_to_list(Path),
                     Headers, Body};
                E -> E
            end;
        _ ->
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, Data} -> recv_http(Sock, <<Acc/binary, Data/binary>>);
                E -> E
            end
    end.

recv_http_body(_Sock, Body, Len) when byte_size(Body) >= Len ->
    {ok, binary:part(Body, 0, Len)};
recv_http_body(Sock, Body, Len) ->
    case gen_tcp:recv(Sock, Len - byte_size(Body), 5000) of
        {ok, Data} -> recv_http_body(Sock, <<Body/binary, Data/binary>>,
                                     Len);
        E -> E
    end.
