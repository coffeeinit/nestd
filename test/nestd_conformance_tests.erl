%% Generic behaviour conformance: the contract any Nestd
%% implementation must satisfy, expressed only through public
%% APIs. See docs/conformance.md.
-module(nestd_conformance_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
run() ->
    Dir = "/tmp/nestd-conformance-test-" ++ os:getpid() ++ "-" ++ integer_to_list(erlang:system_time(microsecond)),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    ensure_started(nestd_router),
    ensure_started(nestd_queue),
    ensure_started(nestd_workflow),
    ensure_started(nestd_cron),
    Tests = [cell_serialisation, kv_ttl, queue_dlq, workflow_steps,
             cron_fires_and_stops, ws_frame, cas_one_winner],
    Results = [begin io:format("test ~p ... ",[T]),
        try ?MODULE:T(), io:format("ok~n"), ok
        catch C:R:St -> io:format("FAIL ~p:~p ~p~n",[C,R,St]), fail end
        end || T <- Tests],
    case lists:member(fail,Results) of
        true -> {error,failures};
        false -> io:format("all ~p conformance tests passed~n",[length(Tests)]), ok end.

ensure_started(Mod) ->
    case whereis(Mod) of
        undefined -> {ok, _} = Mod:start_link(), ok;
        _ -> ok
    end.

uniq(Prefix) ->
    Prefix ++ "-" ++ integer_to_list(erlang:unique_integer([positive])).

%% Concurrent messages to one cell are serialised: every message
%% lands exactly once, count matches, no lost update.
cell_serialisation() ->
    Id = uniq("conf-cell"),
    Self = self(),
    N = 20,
    [spawn(fun() ->
               {ok, _} = nestd_router:send("conf", Id, I),
               Self ! done
           end) || I <- lists:seq(1, N)],
    [receive done -> ok after 5000 -> error(cell_timeout) end ||
     _ <- lists:seq(1, N)],
    {ok, State} = nestd_router:get_state("conf", Id),
    ?assertEqual(N, maps:get(count, State)),
    ?assertEqual(lists:seq(1, N), lists:sort(maps:get(messages, State))).

%% KV value visible before TTL, gone after.
kv_ttl() ->
    Ns = uniq("conf-kv"),
    ok = nestd_kv:put(Ns, "k", <<"v">>, 1),
    ?assertEqual({ok, <<"v">>}, nestd_kv:get(Ns, "k")),
    ok = nestd_kv:put(Ns, "forever", <<"x">>),
    timer:sleep(1200),
    ?assertEqual(not_found, nestd_kv:get(Ns, "k")),
    ?assertEqual({ok, <<"x">>}, nestd_kv:get(Ns, "forever")).

%% Queue: nack up to max attempts dead-letters the message.
queue_dlq() ->
    Q = uniq("conf-q"),
    {ok, Id} = nestd_queue:push(Q, <<"job">>),
    nack_cycle(Q, Id, 3),
    ?assertEqual(empty, nestd_queue:pull(Q)),
    ?assertEqual([{Id, <<"job">>}], nestd_queue:dlq(Q)),
    %% Ack path: pulled + acked never redelivers / dead-letters.
    {ok, Id2} = nestd_queue:push(Q, <<"ok-job">>),
    {ok, Id2, <<"ok-job">>, Tok2} = nestd_queue:pull(Q),
    ok = nestd_queue:ack(Q, Id2, Tok2),
    ?assertEqual(empty, nestd_queue:pull(Q)),
    ?assertEqual([{Id, <<"job">>}], nestd_queue:dlq(Q)).

nack_cycle(_Q, _Id, 0) -> ok;
nack_cycle(Q, Id, N) ->
    {ok, Id, _Body, Tok} = nestd_queue:pull(Q),
    ok = nestd_queue:nack(Q, Id, Tok),
    nack_cycle(Q, Id, N - 1).

%% Workflow advances step by step and completes exactly once.
workflow_steps() ->
    Id = uniq("conf-wf"),
    ok = nestd_workflow:start(Id, [step_a, step_b]),
    ok = nestd_workflow:step_done(Id),
    ok = nestd_workflow:step_done(Id),
    wait_until(fun() ->
                   case nestd_workflow:status(Id) of
                       #{status := completed, done := [step_a, step_b]} ->
                           true;
                       _ -> false
                   end
               end, 3000),
    ?assertEqual({error, completed}, nestd_workflow:step_done(Id)).

%% Cron fires to its cell, and removing it stops further fires.
cron_fires_and_stops() ->
    Id = uniq("conf-cron-cell"),
    CronId = uniq("conf-cron"),
    ok = nestd_cron:add(CronId, 150, "conf", Id, <<"tick">>),
    wait_until(fun() -> cell_count(Id) >= 1 end, 5000),
    ok = nestd_cron:remove(CronId),
    timer:sleep(200),
    Count = cell_count(Id),
    timer:sleep(500),
    ?assertEqual(Count, cell_count(Id)).

cell_count(Id) ->
    {ok, State} = nestd_router:get_state("conf", Id),
    maps:get(count, State).

%% WS: RFC6455 accept-key vector, server frame encode, masked
%% client frame decode round-trip, incomplete frame handling.
ws_frame() ->
    ?assertEqual(<<"s3pPLMBiTxaQ9kYGzzhZRbK+xOo=">>,
                 nestd_ws:accept_key(<<"dGhlIHNhbXBsZSBub25jZQ==">>)),
    Frame = nestd_ws:encode_frame(1, <<"hello">>),
    ?assertEqual({ok, 1, <<"hello">>, <<>>},
                 nestd_ws:decode_frame(Frame)),
    Masked = masked_frame(1, <<"ping">>, <<1, 2, 3, 4>>),
    ?assertEqual({ok, 1, <<"ping">>, <<>>},
                 nestd_ws:decode_frame(Masked)),
    ?assertEqual(incomplete, nestd_ws:decode_frame(<<16#81>>)),
    Big = binary:copy(<<"x">>, 300),
    ?assertEqual({ok, 2, Big, <<>>},
                 nestd_ws:decode_frame(nestd_ws:encode_frame(2, Big))).

masked_frame(Op, Payload, Mask) ->
    Masked = << <<(B bxor binary:at(Mask, I rem 4))>> ||
                {I, B} <- lists:enumerate(0, binary_to_list(Payload)) >>,
    <<(16#80 bor Op), (16#80 bor byte_size(Payload)),
      Mask/binary, Masked/binary>>.

%% CAS: many concurrent creators, exactly one winner.
cas_one_winner() ->
    Key = "conf/cas/" ++ uniq("key"),
    Self = self(),
    N = 20,
    [spawn(fun() -> Self ! {cas, nestd_store:put_cas(Key, I, none)} end) ||
     I <- lists:seq(1, N)],
    Results = [receive {cas, R} -> R
               after 5000 -> error(cas_timeout) end ||
               _ <- lists:seq(1, N)],
    Winners = [R || {ok, _} = R <- Results],
    Losers = [R || {error, conflict} = R <- Results],
    ?assertEqual(1, length(Winners)),
    ?assertEqual(N - 1, length(Losers)),
    {ok, 1, _WinnerValue} = nestd_store:get(Key).

wait_until(_Fun, Timeout) when Timeout =< 0 -> error(wait_timeout);
wait_until(Fun, Timeout) ->
    case Fun() of
        true -> ok;
        false -> timer:sleep(25), wait_until(Fun, Timeout - 25)
    end.
