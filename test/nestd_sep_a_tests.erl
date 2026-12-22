%% SEP-A: larger scale / stress / restart / corrupt-file /
%% no-resurrection suites, one entry point per subsystem.
%%
%% Harness contract: each run_* assumes a FRESH Erlang process
%% and a FRESH NESTD_STORE_DIR (empty store). The app may
%% already be started by the harness; setup/1 binds store_dir
%% from the env var and starts the app if needed (restarting it
%% if it is running against a different store_dir). Restart
%% checks are application:stop/start against the SAME store.
%% In-memory caches that would die with a fresh VM but survive
%% an app restart because the test process owns their ETS table
%% (nestd_sql cache, nestd_sqlite pool) are explicitly dropped
%% after restart, so post-restart reads prove on-disk state.
%%
%% Counts: cell 1000 cells (+500-msg hot cell), kv 5000 keys,
%% kv_fast 10000 keys, queue 5000 items, sql 5000 rows (+sqlite
%% 5000 rows). Every run_* returns ok or raises on first failed
%% assertion; timings and counts are printed.
-module(nestd_sep_a_tests).
-export([run_cell/0, run_kv/0, run_kv_fast/0, run_queue/0,
         run_sql/0]).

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
-define(assertMatch(Pat, Expr),
        (fun() -> case (Expr) of
                      Pat -> ok;
                      Other -> error({assertMatch, ?LINE, Other})
                  end end)()).

%% ---------------- common harness ----------------

setup(Name) ->
    Dir = store_dir_from_env(),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    _ = application:load(nestd),
    Running = lists:keymember(nestd, 1,
                              application:which_applications()),
    case Running andalso nestd_store:dir() =:= Dir of
        true -> ok;
        false ->
            case Running of
                true -> _ = application:stop(nestd), wait_down();
                false ->
                    %% Own ports so parallel suites on default
                    %% ports do not collide; a harness-started
                    %% app keeps whatever ports it chose.
                    application:set_env(nestd, http_port, 19101,
                                        [{persistent, true}]),
                    application:set_env(nestd, ws_port, 19102,
                                        [{persistent, true}])
            end,
            application:set_env(nestd, store_dir, Dir,
                                [{persistent, true}]),
            {ok, _} = application:ensure_all_started(nestd)
    end,
    apply_runtime_env(),
    ?assertEqual(Dir, nestd_store:dir()),
    io:format("sep_a ~s: store_dir=~s~n", [Name, Dir]),
    Dir.

store_dir_from_env() ->
    case os:getenv("NESTD_STORE_DIR") of
        false -> fresh_tmp_dir();
        "" -> fresh_tmp_dir();
        Dir -> strip_trailing_slash(Dir)
    end.

fresh_tmp_dir() ->
    Dir = "/tmp/nestd-sepa-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    os:putenv("NESTD_STORE_DIR", Dir),
    Dir.

strip_trailing_slash("/") -> "/";
strip_trailing_slash(Dir) ->
    case lists:last(Dir) of
        $/ -> strip_trailing_slash(lists:droplast(Dir));
        _ -> Dir
    end.

%% Runtime-read envs, (re)applied after every boot so a config
%% file cannot shrink idle/lease/history under the scale
%% phases. lease_ttl_ms must stay < 30s: claim_cell hardcodes a
%% 10s initial expiry and renewals (at ttl/3) extend it.
%% Local store + term cell backend: the corrupt-file phases
%% address files under store_dir directly.
apply_runtime_env() ->
    application:set_env(nestd, idle_ms, 3600000,
                        [{persistent, true}]),
    application:set_env(nestd, lease_ttl_ms, 15000,
                        [{persistent, true}]),
    application:set_env(nestd, cell_history_cap, 10000,
                        [{persistent, true}]),
    application:set_env(nestd, cell_state_backend, term,
                        [{persistent, true}]),
    application:set_env(nestd, store_backend, local,
                        [{persistent, true}]),
    ok.

restart(Dir) ->
    _ = application:stop(nestd),
    wait_down(),
    application:set_env(nestd, store_dir, Dir,
                        [{persistent, true}]),
    {ok, _} = application:ensure_all_started(nestd),
    apply_runtime_env(),
    ?assertEqual(Dir, nestd_store:dir()),
    ok.

stop_app() ->
    _ = application:stop(nestd),
    wait_down(),
    ok.

wait_down() -> wait_down(200).
wait_down(0) -> error(app_did_not_stop);
wait_down(N) ->
    case {whereis(nestd_router), whereis(nestd_queue),
          whereis(nestd_http)} of
        {undefined, undefined, undefined} ->
            timer:sleep(100), ok;
        _ -> timer:sleep(50), wait_down(N - 1)
    end.

timed(Label, Fun) ->
    S = erlang:monotonic_time(millisecond),
    R = Fun(),
    io:format("sep_a ~s: ~p ms~n",
              [Label, erlang:monotonic_time(millisecond) - S]),
    R.

%% Run Fun(I) for I in 1..N in parallel monitored workers;
%% returns results in I order, raises on any worker crash.
parallel(N, Fun) ->
    Self = self(),
    Refs = [begin
                {Pid, Ref} = spawn_monitor(
                               fun() -> Self ! {done, self(),
                                                Fun(I)} end),
                {Pid, Ref, I}
            end || I <- lists:seq(1, N)],
    collect(Refs, #{}, erlang:monotonic_time(millisecond)
            + 300000).

collect([], Acc, _Deadline) ->
    [maps:get(I, Acc) || I <- lists:sort(maps:keys(Acc))];
collect(Refs, Acc, Deadline) ->
    Timeout = max(0, Deadline -
                     erlang:monotonic_time(millisecond)),
    receive
        {done, Pid, Result} ->
            case lists:keytake(Pid, 1, Refs) of
                {value, {Pid, Ref, I}, Rest} ->
                    erlang:demonitor(Ref, [flush]),
                    collect(Rest, Acc#{I => Result}, Deadline);
                false -> collect(Refs, Acc, Deadline)
            end;
        {'DOWN', _Ref, process, Pid, Reason} ->
            case lists:keyfind(Pid, 1, Refs) of
                {Pid, _, I} ->
                    error({worker_crashed, I, Reason});
                false -> collect(Refs, Acc, Deadline)
            end
    after Timeout ->
        error({parallel_timeout, length(Refs)})
    end.

%% Split List into chunks of at most N.
chunks([], _N) -> [];
chunks(List, N) ->
    {Head, Tail} = lists:split(min(N, length(List)), List),
    [Head | chunks(Tail, N)].

pad(Prefix, Width, I) ->
    lists:flatten(io_lib:format("~s~*..0B", [Prefix, Width, I])).

%% ---------------- cell: 1000 cells ----------------

run_cell() ->
    T0 = erlang:monotonic_time(millisecond),
    Dir = setup("cell"),
    Class = "sepa",
    N = 1000,
    Id = fun(I) -> pad("c", 4, I) end,
    Msg = fun(I, M) -> <<"m-", (integer_to_binary(I))/binary,
                         "-", (integer_to_binary(M))/binary>> end,
    %% 1000 workers, one cell each, 3 sequential messages:
    %% concurrent first-touch (router activation queue) plus
    %% exact per-message reply state.
    timed("cell 1000 concurrent first-touch x3 msgs", fun() ->
        Results = parallel(N, fun(I) ->
            [begin
                 {ok, S} = nestd_router:send(Class, Id(I),
                                             Msg(I, M)),
                 ?assertEqual(M, maps:get(count, S)),
                 ?assertEqual([Msg(I, K)
                               || K <- lists:seq(1, M)],
                              maps:get(messages, S)),
                 ?assertEqual(1, maps:get(activations, S))
             end || M <- lists:seq(1, 3)],
            ok
        end),
        ?assertEqual(lists:duplicate(N, ok), Results)
    end),
    %% Hot cell: 20 workers x 25 msgs, exact count and exact
    %% message set (order is scheduling, set is not).
    HotMsgs = [<<"hot-", (integer_to_binary(W))/binary, "-",
                 (integer_to_binary(M))/binary>>
               || W <- lists:seq(1, 20), M <- lists:seq(1, 25)],
    timed("cell hot 20x25 concurrent msgs", fun() ->
        parallel(20, fun(W) ->
            [{ok, _} = nestd_router:send(
                         Class, "hot",
                         <<"hot-", (integer_to_binary(W))/binary,
                           "-", (integer_to_binary(M))/binary>>)
             || M <- lists:seq(1, 25)],
            ok
        end),
        {ok, Hot} = nestd_router:get_state(Class, "hot"),
        ?assertEqual(500, maps:get(count, Hot)),
        ?assertEqual(lists:sort(HotMsgs),
                     lists:sort(maps:get(messages, Hot)))
    end),
    Resident = nestd_router:list_resident(),
    ?assertEqual(N + 1, length(Resident)),
    ?assertEqual(lists:sort([Id(I) || I <- lists:seq(1, N)]
                            ++ ["hot"]),
                 lists:sort([I || {C, I} <- Resident,
                                  C =:= Class])),
    %% Shed 1..100: resident drops, reactivation preserves
    %% state exactly and bumps activations to 2.
    [{ok, 1} = nestd_router:shed(Class, Id(I))
     || I <- lists:seq(1, 100)],
    ?assertEqual(N + 1 - 100,
                 length(nestd_router:list_resident())),
    [begin
         {ok, S} = nestd_router:get_state(Class, Id(I)),
         ?assertEqual(3, maps:get(count, S)),
         ?assertEqual([Msg(I, M) || M <- lists:seq(1, 3)],
                      maps:get(messages, S)),
         ?assertEqual(2, maps:get(activations, S))
     end || I <- lists:seq(1, 100)],
    %% Delete 991..1000: peek is not_found, never resident.
    [{ok, _} = nestd_router:delete_cell(Class, Id(I))
     || I <- lists:seq(991, 1000)],
    [?assertEqual(not_found,
                  nestd_router:peek_state(Class, Id(I)))
     || I <- lists:seq(991, 1000)],
    %% Restart same store: exact state, activations bump once,
    %% deleted cells stay deleted, hot cell exact.
    timed("cell restart + verify sample", fun() ->
        restart(Dir),
        [?assertEqual(not_found,
                      nestd_router:peek_state(Class, Id(I)))
         || I <- lists:seq(991, 1000)],
        [begin
             {ok, S} = nestd_router:get_state(Class, Id(I)),
             ?assertEqual(3, maps:get(count, S)),
             ?assertEqual([Msg(I, M) || M <- lists:seq(1, 3)],
                          maps:get(messages, S)),
             ?assertEqual(3, maps:get(activations, S))
         end || I <- lists:seq(1, 10)],
        [begin
             {ok, S} = nestd_router:get_state(Class, Id(I)),
             ?assertEqual(3, maps:get(count, S)),
             ?assertEqual([Msg(I, M) || M <- lists:seq(1, 3)],
                          maps:get(messages, S)),
             ?assertEqual(2, maps:get(activations, S))
         end || I <- lists:seq(101, 200)],
        {ok, Hot} = nestd_router:get_state(Class, "hot"),
        ?assertEqual(500, maps:get(count, Hot)),
        ?assertEqual(lists:sort(HotMsgs),
                     lists:sort(maps:get(messages, Hot)))
    end),
    %% Corrupt-file typed / no-resurrection: two victims,
    %% garbage bytes and valid-term wrong shape, in BOTH the
    %% epoch state and the plain mirror.
    [{ok, _} = nestd_router:send(Class, V, <<"v1">>) ||
        V <- ["victim-garbage", "victim-shape"]],
    [{ok, _} = nestd_router:send(Class, V, <<"v2">>) ||
        V <- ["victim-garbage", "victim-shape"]],
    [{ok, 1} = nestd_router:shed(Class, V) ||
        V <- ["victim-garbage", "victim-shape"]],
    stop_app(),
    GDir = filename:join([Dir, "cells", Class,
                          "victim-garbage"]),
    Garbage = <<"sep-a-garbage-not-a-term">>,
    ok = file:write_file(filename:join([GDir, "epoch-1",
                                        "state"]), Garbage),
    ok = file:write_file(filename:join(GDir, "state"), Garbage),
    {ok, _} = nestd_store:put(
                "cells/" ++ Class ++
                "/victim-shape/epoch-1/state",
                {nestd_acked, 1, not_a_map}),
    {ok, _} = nestd_store:put(
                "cells/" ++ Class ++ "/victim-shape/state",
                not_a_map),
    restart(Dir),
    [begin
         ?assertMatch({error, _},
                      nestd_router:send(Class, V, <<"v3">>)),
         ?assertMatch({error, _},
                      nestd_router:peek_state(Class, V)),
         %% Second attempt: still typed, never a fresh cell
         %% silently resurrected over the corrupt state.
         ?assertMatch({error, _},
                      nestd_router:get_state(Class, V))
     end || V <- ["victim-garbage", "victim-shape"]],
    ?assertEqual({ok, Garbage},
                 file:read_file(filename:join(GDir, "state"))),
    ?assertMatch({ok, _, not_a_map},
                 nestd_store:get("cells/" ++ Class ++
                                 "/victim-shape/state")),
    %% Isolation: healthy and brand-new cells unaffected.
    {ok, Healthy} = nestd_router:get_state(Class, Id(500)),
    ?assertEqual(3, maps:get(count, Healthy)),
    {ok, New} = nestd_router:send(Class, "after-corrupt",
                                  <<"alive">>),
    ?assertEqual(1, maps:get(count, New)),
    io:format("SEP_COUNT cell PASS cells=~p msgs=~p hot=500 "
              "restart=ok corrupt=typed total_ms=~p~n",
              [N, N * 3,
               erlang:monotonic_time(millisecond) - T0]),
    ok.

%% ---------------- kv: 5000 keys ----------------

kv_key(I) -> pad("k", 5, I).
kv_val(I) -> <<"v-", (integer_to_binary(I))/binary>>.

run_kv() ->
    T0 = erlang:monotonic_time(millisecond),
    Dir = setup("kv"),
    Ns = "sepa",
    N = 5000,
    %% Concurrent puts: 25 workers x 200 distinct keys.
    timed("kv 5000 concurrent puts", fun() ->
        parallel(25, fun(W) ->
            [ok = nestd_kv:put(Ns, kv_key(I), kv_val(I))
             || I <- lists:seq((W - 1) * 200 + 1, W * 200)],
            ok
        end)
    end),
    verify_kv(Ns, lists:seq(1, N), fun kv_val/1),
    %% Overwrite 1..500 concurrently, exact new values.
    parallel(10, fun(W) ->
        [ok = nestd_kv:put(Ns, kv_key(I),
                           <<"v2-", (integer_to_binary(I))/binary>>)
         || I <- lists:seq((W - 1) * 50 + 1, W * 50)],
        ok
    end),
    verify_kv(Ns, lists:seq(1, 500),
              fun(I) -> <<"v2-", (integer_to_binary(I))/binary>>
              end),
    %% Same-key contention: 20x50 puts, final is one of them,
    %% then a final exact write wins.
    parallel(20, fun(W) ->
        [ok = nestd_kv:put(Ns, "hot",
                           <<W:32, M:32>>)
         || M <- lists:seq(1, 50)],
        ok
    end),
    {ok, HotVal} = nestd_kv:get(Ns, "hot"),
    ?assert(lists:member(HotVal,
                         [<<W:32, M:32>> || W <- lists:seq(1, 20),
                                             M <- lists:seq(1, 50)])),
    ok = nestd_kv:put(Ns, "hot", <<"final">>),
    ?assertEqual({ok, <<"final">>}, nestd_kv:get(Ns, "hot")),
    %% Delete 4501..5000; tombstone defeats a stale replica
    %% write carrying the pre-delete version (no resurrection).
    {ok, _, StaleTs} = nestd_kv:get_versioned(Ns, kv_key(4501)),
    parallel(10, fun(W) ->
        [ok = nestd_kv:delete(Ns, kv_key(I))
         || I <- lists:seq(4500 + (W - 1) * 50 + 1,
                           4500 + W * 50)],
        ok
    end),
    [?assertEqual(not_found, nestd_kv:get(Ns, kv_key(I)))
     || I <- lists:seq(4501, N)],
    ?assertMatch({stale, _},
                 nestd_kv:apply_entry(Ns, kv_key(4501),
                                      {value, <<"zombie">>},
                                      StaleTs)),
    ?assertEqual(not_found, nestd_kv:get(Ns, kv_key(4501))),
    %% TTL: 200 short-lived keys expire; long TTL survives.
    %% TTL is whole-second granularity (expiry = floor(now)+Ttl,
    %% so Ttl=1 can die at the next second tick): use 2s and
    %% sleep past the worst case.
    [ok = nestd_kv:put("sepa-ttl", kv_key(I), kv_val(I), 2)
     || I <- lists:seq(1, 200)],
    [ok = nestd_kv:put("sepa-ttl", "long" ++ integer_to_list(I),
                       kv_val(I), 3600)
     || I <- lists:seq(1, 50)],
    ?assertEqual({ok, kv_val(7)},
                 nestd_kv:get("sepa-ttl", kv_key(7))),
    ?assertMatch({error, {invalid_ttl, _}},
                 nestd_kv:put(Ns, "x", <<"v">>, -1)),
    timer:sleep(2300),
    [?assertEqual(not_found,
                  nestd_kv:get("sepa-ttl", kv_key(I)))
     || I <- lists:seq(1, 200)],
    %% Only the long-TTL keys remain listed.
    {ok, TtlPage, none} = nestd_kv:list_page("sepa-ttl", none,
                                             1000),
    ?assertEqual(lists:sort(["long" ++ integer_to_list(I)
                             || I <- lists:seq(1, 50)]),
                 TtlPage),
    %% Paged list over 4500 live + hot: non-divisor page size,
    %% concatenated pages exact, sorted, no duplicates.
    ExpectedLive = lists:sort([kv_key(I)
                               || I <- lists:seq(1, 4500)]
                              ++ ["hot"]),
    timed("kv paged list 4501 keys limit=777", fun() ->
        Pages = collect_pages(Ns, none, 777, []),
        ?assertEqual(6, length(Pages)),
        ?assertEqual(ExpectedLive, lists:append(Pages))
    end),
    %% Raw store listing includes tombstone files.
    ?assertEqual(N + 1, length(nestd_kv:list(Ns))),
    %% Trailing-slash store_dir must not break listing.
    application:set_env(nestd, store_dir, Dir ++ "/",
                        [{persistent, true}]),
    ?assertEqual(N + 1, length(nestd_kv:list(Ns))),
    application:set_env(nestd, store_dir, Dir,
                        [{persistent, true}]),
    %% Restart: live exact, deleted/expired stay gone.
    timed("kv restart + verify", fun() ->
        restart(Dir),
        verify_kv(Ns, lists:seq(501, 4500), fun kv_val/1),
        verify_kv(Ns, lists:seq(1, 500),
                  fun(I) -> <<"v2-",
                              (integer_to_binary(I))/binary>>
                  end),
        ?assertEqual({ok, <<"final">>},
                     nestd_kv:get(Ns, "hot")),
        [?assertEqual(not_found, nestd_kv:get(Ns, kv_key(I)))
         || I <- lists:seq(4501, N)],
        [?assertEqual(not_found,
                      nestd_kv:get("sepa-ttl", kv_key(I)))
         || I <- lists:seq(1, 200)],
        ?assertEqual({ok, kv_val(3)},
                     nestd_kv:get("sepa-ttl", "long3"))
    end),
    %% Corrupt one live key + one wrong-shape key: typed from
    %% get/put/delete, bytes untouched, list_page skips both,
    %% neighbours exact, still typed after restart, restoring
    %% the original bytes brings back the original value (the
    %% attempted overwrite never resurrects).
    Victim = kv_key(2500),
    VictimPath = filename:join([Dir, "kv", Ns, Victim]),
    {ok, OrigBytes} = file:read_file(VictimPath),
    Garbage = <<"sep-a-kv-garbage">>,
    ok = file:write_file(VictimPath, Garbage),
    {ok, _} = nestd_store:put("kv/" ++ Ns ++ "/weird",
                              weird_shape),
    [begin
         ?assertMatch({error, {corrupt, _}},
                      nestd_kv:get(Ns, K)),
         ?assertMatch({error, {corrupt, _}},
                      nestd_kv:put(Ns, K, <<"overwrite">>)),
         ?assertMatch({error, {corrupt, _}},
                      nestd_kv:delete(Ns, K))
     end || K <- [Victim, "weird"]],
    ?assertEqual({ok, Garbage}, file:read_file(VictimPath)),
    Pages2 = collect_pages(Ns, none, 1000, []),
    ?assertEqual(ExpectedLive -- [Victim],
                 lists:append(Pages2)),
    restart(Dir),
    ?assertMatch({error, {corrupt, _}}, nestd_kv:get(Ns, Victim)),
    ?assertEqual({ok, kv_val(2499)},
                 nestd_kv:get(Ns, kv_key(2499))),
    ?assertEqual({ok, kv_val(2501)},
                 nestd_kv:get(Ns, kv_key(2501))),
    ok = file:write_file(VictimPath, OrigBytes),
    ?assertEqual({ok, kv_val(2500)}, nestd_kv:get(Ns, Victim)),
    ok = nestd_store:delete("kv/" ++ Ns ++ "/weird"),
    ?assertEqual(not_found, nestd_kv:get(Ns, "weird")),
    io:format("SEP_COUNT kv PASS keys=~p live=4501 ttl=200 "
              "deleted=500 restart=ok corrupt=typed "
              "total_ms=~p~n",
              [N, erlang:monotonic_time(millisecond) - T0]),
    ok.

verify_kv(Ns, Is, ValFun) ->
    parallel(25, fun(W) ->
        Mine = [I || I <- Is, (I rem 25) =:= (W rem 25)],
        [?assertEqual({ok, ValFun(I)},
                      nestd_kv:get(Ns, kv_key(I))) || I <- Mine],
        ok
    end),
    ok.

collect_pages(Ns, Cursor, Limit, Acc) ->
    {ok, Page, Next} = nestd_kv:list_page(Ns, Cursor, Limit),
    ?assertEqual(lists:sort(Page), Page),
    case Next of
        none -> lists:reverse([Page | Acc]);
        _ ->
            ?assertEqual(lists:last(Page), Next),
            collect_pages(Ns, Next, Limit, [Page | Acc])
    end.

%% ---------------- kv_fast: 10000 keys ----------------

run_kv_fast() ->
    T0 = erlang:monotonic_time(millisecond),
    Dir = setup("kv_fast"),
    {ok, _} = nestd_kv_fast:ensure_started(),
    ok = nestd_kv_fast:clear(),
    Ns = "sepa-fast",
    N = 10000,
    Key = fun(I) -> pad("k", 5, I) end,
    Val = fun(I) -> <<"fv-", (integer_to_binary(I))/binary>> end,
    %% put_many 10000 dirty, overwrite 1..1000 individually,
    %% put_sync 500 separate keys (clean, durable immediately).
    timed("kv_fast put_many 10000 + 1000 put + 500 put_sync",
          fun() ->
        ok = nestd_kv_fast:put_many(
               Ns, [{Key(I), Val(I)} || I <- lists:seq(1, N)]),
        [ok = nestd_kv_fast:put(
                Ns, Key(I),
                <<"fv2-", (integer_to_binary(I))/binary>>)
         || I <- lists:seq(1, 1000)],
        [ok = nestd_kv_fast:put_sync(Ns, "sync" ++
                                     integer_to_list(I),
                                     Val(I))
         || I <- lists:seq(1, 500)],
        Stats = nestd_kv_fast:stats(),
        ?assertEqual(N, maps:get(dirty, Stats)),
        ?assertEqual(N + 500, maps:get(entries, Stats)),
        %% Dirty values served from ETS, not yet in nestd_kv.
        ?assertEqual({ok, <<"fv2-7">>},
                     nestd_kv_fast:get(Ns, Key(7))),
        ?assertEqual(not_found, nestd_kv:get(Ns, Key(7))),
        ?assertEqual({ok, Val(7)},
                     nestd_kv:get(Ns, "sync7"))
    end),
    %% get_many exact over all 10000.
    All = nestd_kv_fast:get_many(Ns, [Key(I)
                                      || I <- lists:seq(1, N)]),
    ?assertEqual([{Key(I),
                   {ok, case I =< 1000 of
                            true -> <<"fv2-",
                                      (integer_to_binary(I))/binary>>;
                            false -> Val(I)
                        end}} || I <- lists:seq(1, N)], All),
    %% Delete 9501..10000 while dirty: flush must persist
    %% exactly the other 9500 and never resurrect the deleted.
    [ok = nestd_kv_fast:delete(Ns, Key(I))
     || I <- lists:seq(9501, N)],
    timed("kv_fast flush 9500", fun() ->
        ?assertEqual({ok, 9500}, nestd_kv_fast:flush()),
        ?assertEqual(0, maps:get(dirty,
                                 nestd_kv_fast:stats())),
        ?assertEqual({ok, 0}, nestd_kv_fast:flush())
    end),
    parallel(25, fun(W) ->
        [?assertEqual({ok, case I =< 1000 of
                                true -> <<"fv2-",
                                          (integer_to_binary(I))/binary>>;
                                false -> Val(I)
                            end},
                      nestd_kv:get(Ns, Key(I)))
         || I <- lists:seq(1, 9500), (I rem 25) =:= (W rem 25)],
        ok
    end),
    [begin
         ?assertEqual(not_found, nestd_kv:get(Ns, Key(I))),
         ?assertEqual(not_found, nestd_kv_fast:get(Ns, Key(I)))
     end || I <- lists:seq(9501, N)],
    %% Concurrent puts racing repeated flushes lose nothing.
    RaceNs = "sepa-race",
    timed("kv_fast concurrent put/flush race 2000", fun() ->
        Self = self(),
        Workers = [spawn_monitor(fun() ->
                       [ok = nestd_kv_fast:put(
                               RaceNs, Key(I), Val(I))
                        || I <- lists:seq((W - 1) * 200 + 1,
                                          W * 200)],
                       Self ! {done, self(), ok}
                   end) || W <- lists:seq(1, 10)],
        [nestd_kv_fast:flush() || _ <- lists:seq(1, 20)],
        [receive {done, Pid, ok} ->
                     erlang:demonitor(Ref, [flush])
         after 60000 -> error(race_worker_timeout)
         end || {Pid, Ref} <- Workers],
        flush_until_clean(100),
        [?assertEqual({ok, Val(I)},
                      nestd_kv:get(RaceNs, Key(I)))
         || I <- lists:seq(1, 2000)]
    end),
    %% Unflushed dirty data is lost on restart (documented
    %% semantics); flushed + put_sync data exact; deleted
    %% stays deleted.
    [ok = nestd_kv_fast:put("sepa-unflushed", Key(I), Val(I))
     || I <- lists:seq(1, 1000)],
    [ok = nestd_kv_fast:delete("sepa-unflushed", Key(I))
     || I <- lists:seq(1, 100)],
    restart(Dir),
    {ok, _} = nestd_kv_fast:ensure_started(),
    [?assertEqual(not_found,
                  nestd_kv_fast:get("sepa-unflushed", Key(I)))
     || I <- lists:seq(1, 1000)],
    parallel(25, fun(W) ->
        [?assertEqual({ok, case I =< 1000 of
                                true -> <<"fv2-",
                                          (integer_to_binary(I))/binary>>;
                                false -> Val(I)
                            end},
                      nestd_kv_fast:get(Ns, Key(I)))
         || I <- lists:seq(1, 9500), (I rem 25) =:= (W rem 25)],
        ok
    end),
    [?assertEqual(not_found, nestd_kv_fast:get(Ns, Key(I)))
     || I <- lists:seq(9501, N)],
    [?assertEqual({ok, Val(I)},
                  nestd_kv_fast:get(Ns, "sync" ++
                                    integer_to_list(I)))
     || I <- lists:seq(1, 500)],
    %% TTL dirty entries expire in ETS and are dropped by
    %% flush, never persisted; long TTL flushes and survives.
    [ok = nestd_kv_fast:put("sepa-fttl", Key(I), Val(I), 1)
     || I <- lists:seq(1, 100)],
    timer:sleep(1300),
    [?assertEqual(not_found,
                  nestd_kv_fast:get("sepa-fttl", Key(I)))
     || I <- lists:seq(1, 100)],
    ?assertEqual({ok, 0}, nestd_kv_fast:flush()),
    [?assertEqual(not_found, nestd_kv:get("sepa-fttl", Key(I)))
     || I <- lists:seq(1, 100)],
    [ok = nestd_kv_fast:put("sepa-fttl", "long" ++
                            integer_to_list(I), Val(I), 3600)
     || I <- lists:seq(1, 100)],
    ?assertEqual({ok, 100}, nestd_kv_fast:flush()),
    restart(Dir),
    {ok, _} = nestd_kv_fast:ensure_started(),
    [?assertEqual({ok, Val(I)},
                  nestd_kv_fast:get("sepa-fttl", "long" ++
                                    integer_to_list(I)))
     || I <- lists:seq(1, 100)],
    %% Corrupt underlying kv entry: typed {error,{corrupt,_}}
    %% from get/put_sync/delete/flush, never a crash and never
    %% masked as not_found; dirty entry stays dirty until the
    %% file is restored, then flush lands it exactly.
    ok = nestd_kv_fast:put_sync(Ns, "victim", <<"orig">>),
    ok = nestd_kv_fast:invalidate(Ns, "victim"),
    VictimPath = filename:join([Dir, "kv", Ns, "victim"]),
    {ok, OrigBytes} = file:read_file(VictimPath),
    Garbage = <<"sep-a-kvfast-garbage">>,
    ok = file:write_file(VictimPath, Garbage),
    ?assertMatch({error, {corrupt, _}},
                 nestd_kv_fast:get(Ns, "victim")),
    ?assertEqual([{"victim", {error, {corrupt,
                                      "kv/" ++ Ns ++
                                      "/victim"}}}],
                 nestd_kv_fast:get_many(Ns, ["victim"])),
    ?assertMatch({error, {corrupt, _}},
                 nestd_kv_fast:put_sync(Ns, "victim",
                                        <<"new">>)),
    ?assertMatch({error, {invalid_ttl, _}},
                 nestd_kv_fast:put_sync(Ns, "victim",
                                        <<"new">>, -1)),
    ?assertMatch({error, {corrupt, _}},
                 nestd_kv_fast:delete(Ns, "victim")),
    ?assertMatch({error, {corrupt, _}},
                 nestd_kv_fast:get(Ns, "victim")),
    ok = nestd_kv_fast:put(Ns, "victim", <<"dirty-new">>),
    ?assertMatch({error, _}, nestd_kv_fast:flush()),
    ?assertEqual(1, maps:get(dirty, nestd_kv_fast:stats())),
    ?assertEqual({ok, Garbage}, file:read_file(VictimPath)),
    ok = file:write_file(VictimPath, OrigBytes),
    ?assertEqual({ok, 1}, nestd_kv_fast:flush()),
    ?assertEqual({ok, <<"dirty-new">>},
                 nestd_kv:get(Ns, "victim")),
    io:format("SEP_COUNT kv_fast PASS keys=~p flushed=9500 "
              "deleted=500 race=2000 restart=ok "
              "corrupt=typed total_ms=~p~n",
              [N, erlang:monotonic_time(millisecond) - T0]),
    ok.

flush_until_clean(0) -> error(flush_never_clean);
flush_until_clean(N) ->
    {ok, _} = nestd_kv_fast:flush(),
    case maps:get(dirty, nestd_kv_fast:stats()) of
        0 -> ok;
        _ -> flush_until_clean(N - 1)
    end.

%% ---------------- queue: 5000 items ----------------

run_queue() ->
    T0 = erlang:monotonic_time(millisecond),
    Dir = setup("queue"),
    Q = "sepa-q",
    N = 5000,
    Body = fun(I) -> <<"job-", (integer_to_binary(I))/binary>>
           end,
    %% Concurrent producers: 25x200 individual pushes; ids are
    %% exactly 1..5000, body-per-id recorded for later checks.
    IdBody = timed("queue 5000 concurrent pushes", fun() ->
        PerWorker = parallel(25, fun(W) ->
            [begin
                 {ok, Id} = nestd_queue:push(Q, Body(I)),
                 {Id, Body(I)}
             end || I <- lists:seq((W - 1) * 200 + 1, W * 200)]
        end),
        Pairs = lists:append(PerWorker),
        ?assertEqual(lists:seq(1, N),
                     lists:sort([Id || {Id, _} <- Pairs])),
        maps:from_list(Pairs)
    end),
    ?assertEqual(#{ready => N, inflight => 0, dlq => 0},
                 nestd_queue:depth(Q)),
    %% Pull 2000 FIFO with distinct 32-byte delivery tokens.
    {ok, Batch1} = nestd_queue:pull_batch(Q, 2000),
    ?assertEqual(lists:seq(1, 2000),
                 [Id || {Id, _, _} <- Batch1]),
    [?assertEqual(maps:get(Id, IdBody), B)
     || {Id, B, _} <- Batch1],
    Tokens1 = [T || {_, _, T} <- Batch1],
    ?assertEqual(2000, length(lists:usort(Tokens1))),
    [?assertEqual(32, byte_size(T)) || T <- Tokens1],
    %% Token discipline: tokenless, foreign, wrong and unknown
    %% are typed and change nothing.
    {ok, OtherId} = nestd_queue:push("sepa-other", <<"x">>),
    {ok, OtherId, _, ForeignTok} =
        nestd_queue:pull("sepa-other"),
    [{FirstId, _, FirstTok} | _] = Batch1,
    ?assertEqual({error, delivery_token_required},
                 nestd_queue:ack(Q, FirstId)),
    ?assertEqual({error, delivery_token_required},
                 nestd_queue:nack(Q, FirstId)),
    ?assertEqual({error, invalid_delivery_token},
                 nestd_queue:ack(Q, FirstId, ForeignTok)),
    ?assertEqual({error, invalid_delivery_token},
                 nestd_queue:nack(Q, FirstId,
                                  binary:copy(<<"0">>, 32))),
    ?assertEqual({error, unknown},
                 nestd_queue:ack(Q, 999999, FirstTok)),
    ?assertEqual({error, delivery_token_required},
                 nestd_queue:ack_batch(Q, [FirstId])),
    ?assertEqual(#{ready => 3000, inflight => 2000, dlq => 0},
                 nestd_queue:depth(Q)),
    ok = nestd_queue:ack("sepa-other", OtherId, ForeignTok),
    %% Ack 1500 in one batch; re-acking is typed unknown and
    %% acks nothing extra.
    {AckPart, NackPart} = lists:split(1500, Batch1),
    ok = nestd_queue:ack_batch(
           Q, [{Id, T} || {Id, _, T} <- AckPart]),
    ?assertMatch({error, {unknown, _}},
                 nestd_queue:ack_batch(
                   Q, [{Id, T} || {Id, _, T} <- AckPart])),
    ?assertEqual(#{ready => 3000, inflight => 500, dlq => 0},
                 nestd_queue:depth(Q)),
    %% Nack the other 500 concurrently (individual nack/3).
    OldTokens = maps:from_list([{Id, T}
                                 || {Id, _, T} <- NackPart]),
    NackChunks = chunks(NackPart, 50),
    parallel(length(NackChunks), fun(W) ->
        [ok = nestd_queue:nack(Q, Id, T)
         || {Id, _, T} <- lists:nth(W, NackChunks)],
        ok
    end),
    ?assertEqual(#{ready => 3500, inflight => 0, dlq => 0},
                 nestd_queue:depth(Q)),
    %% Redelivery: untouched 2001..5000 first in FIFO order,
    %% then the nacked 1501..2000 as a set with rotated tokens;
    %% stale tokens can neither ack nor nack.
    {ok, Batch2} = nestd_queue:pull_batch(Q, 3500),
    {Fresh, Redelivered} = lists:split(3000, Batch2),
    ?assertEqual(lists:seq(2001, 5000),
                 [Id || {Id, _, _} <- Fresh]),
    ?assertEqual(lists:seq(1501, 2000),
                 lists:sort([Id || {Id, _, _} <- Redelivered])),
    [begin
         ?assertEqual(maps:get(Id, IdBody), B),
         ?assert(T =/= maps:get(Id, OldTokens)),
         ?assertEqual({error, invalid_delivery_token},
                      nestd_queue:ack(
                        Q, Id, maps:get(Id, OldTokens)))
     end || {Id, B, T} <- Redelivered],
    ok = nestd_queue:ack_batch(
           Q, [{Id, T} || {Id, _, T} <- Fresh]),
    ?assertEqual(#{ready => 0, inflight => 500, dlq => 0},
                 nestd_queue:depth(Q)),
    %% DLQ: 300 items, 3 pull/nack rounds, exact DLQ contents.
    DlqQ = "sepa-dlq",
    DlqBody = fun(I) -> <<"dlq-", (integer_to_binary(I))/binary>>
              end,
    {ok, DlqIds} = nestd_queue:push_batch(
                     DlqQ, [DlqBody(I)
                            || I <- lists:seq(1, 300)]),
    ?assertEqual(lists:seq(1, 300), DlqIds),
    LastDlqTokens = lists:foldl(
        fun(_Round, _Prev) ->
            {ok, Batch} = nestd_queue:pull_batch(DlqQ, 300),
            ?assertEqual(300, length(Batch)),
            Cs = chunks(Batch, 30),
            parallel(length(Cs), fun(W) ->
                [ok = nestd_queue:nack(DlqQ, Id, T)
                 || {Id, _, T} <- lists:nth(W, Cs)],
                ok
            end),
            maps:from_list([{Id, T} || {Id, _, T} <- Batch])
        end, #{}, lists:seq(1, 3)),
    ?assertEqual(#{ready => 0, inflight => 0, dlq => 300},
                 nestd_queue:depth(DlqQ)),
    ?assertEqual([{I, DlqBody(I)} || I <- lists:seq(1, 300)],
                 lists:sort(nestd_queue:dlq(DlqQ))),
    ?assertEqual(empty, nestd_queue:pull(DlqQ)),
    ?assertEqual({error, unknown},
                 nestd_queue:ack(DlqQ, 1,
                                 maps:get(1, LastDlqTokens))),
    %% Visibility expiry: redelivery rotates tokens, old token
    %% stale, new ack_batch lands, queue empties.
    VisQ = "sepa-vis",
    {ok, _} = nestd_queue:push_batch(
                VisQ, [Body(I) || I <- lists:seq(1, 100)]),
    {ok, Vis1} = nestd_queue:pull_batch(VisQ, 100, 50),
    timer:sleep(150),
    {ok, Vis2} = nestd_queue:pull_batch(VisQ, 100),
    ?assertEqual([Id || {Id, _, _} <- Vis1],
                 [Id || {Id, _, _} <- Vis2]),
    [{VisId, _, VisOldTok} | _] = Vis1,
    ?assertEqual({error, invalid_delivery_token},
                 nestd_queue:ack(VisQ, VisId, VisOldTok)),
    ok = nestd_queue:ack_batch(
           VisQ, [{Id, T} || {Id, _, T} <- Vis2]),
    ?assertEqual(#{ready => 0, inflight => 0, dlq => 0},
                 nestd_queue:depth(VisQ)),
    %% Concurrent consumers, batch and single pull: exact id
    %% sets, no duplicates, nothing left.
    ConcQ = "sepa-conc",
    {ok, _} = nestd_queue:push_batch(
                ConcQ, [Body(I) || I <- lists:seq(1, 2000)]),
    timed("queue 20 concurrent batch consumers x100", fun() ->
        PerWorker = parallel(20, fun(_W) ->
            {ok, Batch} = nestd_queue:pull_batch(ConcQ, 100),
            ok = nestd_queue:ack_batch(
                   ConcQ, [{Id, T} || {Id, _, T} <- Batch]),
            [Id || {Id, _, _} <- Batch]
        end),
        ?assertEqual(lists:seq(1, 2000),
                     lists:sort(lists:append(PerWorker)))
    end),
    SingleQ = "sepa-single",
    {ok, _} = nestd_queue:push_batch(
                SingleQ, [Body(I) || I <- lists:seq(1, 1000)]),
    timed("queue 20 concurrent single pull/ack x1000", fun() ->
        PerWorker = parallel(20, fun(_W) ->
            pull_ack_loop(SingleQ, [])
        end),
        ?assertEqual(lists:seq(1, 1000),
                     lists:sort(lists:append(PerWorker)))
    end),
    %% Restart with 500 inflight on Q: they become ready, a
    %% pre-restart token still acks/nacks exactly once, acked
    %% items never resurrect, DLQ unchanged, ids continue.
    PreRestart = maps:from_list([{Id, T}
                                  || {Id, _, T} <- Redelivered]),
    timed("queue restart + recover 500 inflight", fun() ->
        restart(Dir),
        ?assertEqual(#{ready => 500, inflight => 0, dlq => 0},
                     nestd_queue:depth(Q)),
        ?assertEqual([{I, DlqBody(I)}
                      || I <- lists:seq(1, 300)],
                     lists:sort(nestd_queue:dlq(DlqQ))),
        ok = nestd_queue:ack(Q, 1501,
                             maps:get(1501, PreRestart)),
        ok = nestd_queue:nack(Q, 1502,
                              maps:get(1502, PreRestart)),
        ?assertEqual({error, invalid_delivery_token},
                     nestd_queue:ack(
                       Q, 1502, maps:get(1502, PreRestart))),
        {ok, Rest} = nestd_queue:pull_batch(Q, 1000),
        ?assertEqual(lists:seq(1502, 2000),
                     lists:sort([Id || {Id, _, _} <- Rest])),
        [?assertEqual(maps:get(Id, IdBody), B)
         || {Id, B, _} <- Rest],
        ok = nestd_queue:ack_batch(
               Q, [{Id, T} || {Id, _, T} <- Rest]),
        ?assertEqual(empty, nestd_queue:pull(Q)),
        ?assertEqual(#{ready => 0, inflight => 0, dlq => 0},
                     nestd_queue:depth(Q)),
        {ok, 5001} = nestd_queue:push(Q, <<"after-restart">>),
        {ok, 5001, <<"after-restart">>, Tok} =
            nestd_queue:pull(Q),
        ok = nestd_queue:ack(Q, 5001, Tok)
    end),
    %% Corrupt log tail, three flavours, each while stopped:
    %% torn partial frame, valid-CRC unknown event, valid-CRC
    %% wrong-typed event. Boot must succeed, prior state exact,
    %% corrupt frame and everything after it truncated, acked
    %% items never resurrect, ids continue from real state.
    LogPath = filename:join(Dir, "queues.log"),
    CorruptFrames = [<<100:32, 1:32, "partial">>,
                     queue_frame({bogus_event, 123}),
                     queue_frame({push, Q, "bad-id",
                                  <<"zombie">>})],
    lists:foldl(
      fun(Frame, NextId) ->
          stop_app(),
          {ok, Fd} = file:open(LogPath, [append, raw, binary]),
          ok = file:write(Fd, Frame),
          ok = file:close(Fd),
          restart(Dir),
          ?assertEqual(#{ready => 0, inflight => 0, dlq => 0},
                       nestd_queue:depth(Q)),
          ?assertEqual(300, length(nestd_queue:dlq(DlqQ))),
          ?assertEqual(empty, nestd_queue:pull(Q)),
          {ok, NextId} = nestd_queue:push(Q, <<"post-corrupt">>),
          {ok, NextId, <<"post-corrupt">>, Tok} =
              nestd_queue:pull(Q),
          ok = nestd_queue:ack(Q, NextId, Tok),
          NextId + 1
      end, 5002, CorruptFrames),
    io:format("SEP_COUNT queue PASS pushed=~p acked=5000 "
              "nacked=500 dlq=300 vis=100 conc=3000 "
              "restart=ok corrupt=3x-truncated total_ms=~p~n",
              [N, erlang:monotonic_time(millisecond) - T0]),
    ok.

pull_ack_loop(Q, Acc) ->
    case nestd_queue:pull(Q) of
        empty -> Acc;
        {ok, Id, _Body, Tok} ->
            ok = nestd_queue:ack(Q, Id, Tok),
            pull_ack_loop(Q, [Id | Acc])
    end.

queue_frame(Event) ->
    Bin = term_to_binary(Event),
    <<(byte_size(Bin)):32, (erlang:crc32(Bin)):32, Bin/binary>>.

%% ---------------- sql + sqlite: 5000 rows each ----------------

sql_row(I) ->
    #{<<"id">> => I, <<"grp">> => I rem 10,
      <<"name">> => <<"n-", (integer_to_binary(I))/binary>>,
      <<"val">> => I * 7}.

run_sql() ->
    T0 = erlang:monotonic_time(millisecond),
    Dir = setup("sql"),
    Db = "sepa",
    Table = "items",
    N = 5000,
    ok = nestd_sql:create_table(Db, Table),
    ?assertEqual({error, exists},
                 nestd_sql:create_table(Db, Table)),
    ok = nestd_sql:create_index(Db, Table, <<"id">>,
                                #{unique => true}),
    ok = nestd_sql:create_index(Db, Table, <<"grp">>),
    ?assertEqual([Table], nestd_sql:tables(Db)),
    ?assertEqual([{Table, <<"grp">>}, {Table, <<"id">>}],
                 nestd_sql:indexes(Db)),
    %% Batch insert 5000 in 10 batches, cumulative counts.
    timed("sql insert_batch 5000", fun() ->
        lists:foldl(
          fun(Chunk, Expected) ->
              {ok, Expected} = nestd_sql:insert_batch(
                                 Db, Table,
                                 [sql_row(I) || I <- Chunk]),
              Expected + 500
          end, 500, chunks(lists:seq(1, N), 500))
    end),
    %% Concurrent single inserts 5001..5100.
    parallel(10, fun(W) ->
        [{ok, _} = nestd_sql:insert(Db, Table, sql_row(I))
         || I <- lists:seq(5000 + (W - 1) * 10 + 1,
                           5000 + W * 10)],
        ok
    end),
    %% Unique index: single and in-batch duplicates rejected,
    %% nothing from the bad batch lands.
    ?assertMatch({error, {unique_violation, <<"id">>, 42}},
                 nestd_sql:insert(Db, Table, sql_row(42))),
    ?assertMatch({error, {unique_violation, <<"id">>}},
                 nestd_sql:insert_batch(
                   Db, Table, [sql_row(6101), sql_row(6101),
                               sql_row(6102)])),
    ?assertEqual({ok, []},
                 nestd_sql:select(Db, Table, #{<<"id">> => 6101})),
    %% Select exact: order for the batch range, set overall,
    %% indexed grp and id lookups exact rows.
    {ok, All1} = nestd_sql:select(Db, Table),
    ?assertEqual(5100, length(All1)),
    ?assertEqual(lists:seq(1, N),
                 [maps:get(<<"id">>, R)
                  || R <- lists:sublist(All1, N)]),
    ?assertEqual(lists:seq(1, 5100),
                 lists:sort([maps:get(<<"id">>, R)
                             || R <- All1])),
    {ok, Grp3} = nestd_sql:select(Db, Table, #{<<"grp">> => 3}),
    %% Batch range in exact order; concurrent range exact set.
    ?assertEqual([I || I <- lists:seq(1, 5000), I rem 10 =:= 3],
                 [maps:get(<<"id">>, R) || R <- Grp3,
                  maps:get(<<"id">>, R) =< 5000]),
    ?assertEqual([I || I <- lists:seq(1, 5100), I rem 10 =:= 3],
                 lists:sort([maps:get(<<"id">>, R)
                             || R <- Grp3])),
    ?assertEqual({ok, [sql_row(4242)]},
                 nestd_sql:select(Db, Table,
                                  #{<<"id">> => 4242})),
    ?assertEqual({error, unknown_table},
                 nestd_sql:select(Db, "nope")),
    %% Transactions: commit 100, rollback 50, ops-rollback on
    %% unique violation, manual begin/rollback + begin/commit,
    %% and a write-conflict commit that lands nothing staged.
    {ok, _} = nestd_sql:transaction_ops(
                Db, [{insert, Table, sql_row(I)}
                     || I <- lists:seq(6001, 6100)]),
    ?assertMatch({error, {rollback, nope}},
                 nestd_sql:transaction(
                   Db, fun() ->
                           [{ok, _} = nestd_sql:insert(
                                        Db, Table, sql_row(I))
                            || I <- lists:seq(7001, 7050)],
                           {rollback, nope}
                       end)),
    ?assertMatch({error, {unique_violation, _, _}},
                 nestd_sql:transaction_ops(
                   Db, [{insert, Table, sql_row(8001)},
                        {insert, Table, sql_row(1)}])),
    ok = nestd_sql:begin_tx(Db),
    {ok, _} = nestd_sql:insert(Db, Table, sql_row(9001)),
    ok = nestd_sql:rollback_tx(Db),
    ok = nestd_sql:begin_tx(Db),
    {ok, _} = nestd_sql:insert(Db, Table, sql_row(9002)),
    ok = nestd_sql:commit_tx(Db),
    ?assertEqual({ok, 1},
                 nestd_sql:delete(Db, Table,
                                  #{<<"id">> => 9002})),
    ok = nestd_sql:begin_tx(Db),
    {ok, _} = nestd_sql:insert(Db, Table, sql_row(10002)),
    Self = self(),
    spawn(fun() ->
              Self ! {other_insert,
                      nestd_sql:insert(Db, Table,
                                       sql_row(10001))}
          end),
    receive {other_insert, {ok, _}} -> ok
    after 30000 -> error(other_insert_timeout) end,
    ?assertMatch({error, {tx_conflict, Db}},
                 nestd_sql:commit_tx(Db)),
    [?assertEqual({ok, []},
                  nestd_sql:select(Db, Table, #{<<"id">> => I}))
     || I <- [7001, 7050, 8001, 9001, 10002]],
    ?assertEqual({ok, [sql_row(10001)]},
                 nestd_sql:select(Db, Table,
                                  #{<<"id">> => 10001})),
    ?assertEqual({ok, 1},
                 nestd_sql:delete(Db, Table,
                                  #{<<"id">> => 10001})),
    {ok, All2} = nestd_sql:select(Db, Table),
    ?assertEqual(5200, length(All2)),
    %% Deletes: whole grp, then individual ids; exact counts
    %% and exact remaining id set.
    Present = lists:seq(1, 5100) ++ lists:seq(6001, 6100),
    {ok, 520} = nestd_sql:delete(Db, Table, #{<<"grp">> => 0}),
    DeletedSingles = lists:foldl(
        fun(I, Acc) ->
            {ok, D} = nestd_sql:delete(Db, Table,
                                       #{<<"id">> => I}),
            Acc + D
        end, 0, lists:seq(1, 100)),
    ?assertEqual(90, DeletedSingles),
    ExpectedIds = [I || I <- Present, I rem 10 =/= 0, I > 100],
    {ok, All3} = nestd_sql:select(Db, Table),
    ?assertEqual(ExpectedIds,
                 lists:sort([maps:get(<<"id">>, R)
                             || R <- All3])),
    ?assertEqual({ok, []},
                 nestd_sql:select(Db, Table, #{<<"grp">> => 0})),
    %% Restart + drop the test-process-owned ETS cache so the
    %% read proves disk: exact rows, index, unique still on.
    timed("sql restart + verify", fun() ->
        restart(Dir),
        drop_sql_caches(),
        {ok, All4} = nestd_sql:select(Db, Table),
        ?assertEqual(ExpectedIds,
                     lists:sort([maps:get(<<"id">>, R)
                                 || R <- All4])),
        {ok, Grp3b} = nestd_sql:select(Db, Table,
                                       #{<<"grp">> => 3}),
        ?assertEqual([I || I <- ExpectedIds, I rem 10 =:= 3],
                     lists:sort([maps:get(<<"id">>, R)
                                 || R <- Grp3b])),
        ?assertMatch({error, {unique_violation, _, _}},
                     nestd_sql:insert(Db, Table, sql_row(4242))),
        {ok, _} = nestd_sql:insert(Db, Table, sql_row(11001)),
        ?assertEqual({ok, 1},
                     nestd_sql:delete(Db, Table,
                                      #{<<"id">> => 11001}))
    end),
    %% ---- real SQLite engine, 5000 rows ----
    ?assertEqual(true, nestd_sqlite:available()),
    DbFile = filename:join(Dir, "sepa-sqlite.db"),
    {ok, _} = nestd_sqlite:exec_batch(
                DbFile,
                ["CREATE TABLE t(id INTEGER PRIMARY KEY, "
                 "grp INTEGER, name TEXT, val INTEGER)",
                 "CREATE INDEX t_grp ON t(grp)"]),
    timed("sqlite insert 5000 in 5 batches", fun() ->
        [begin
             Stmts = [lists:flatten(
                        io_lib:format(
                          "INSERT INTO t VALUES "
                          "(~p,~p,'n-~p',~p)",
                          [I, I rem 10, I, I * 7]))
                      || I <- Chunk],
             {ok, _} = nestd_sqlite:exec_batch(DbFile, Stmts)
         end || Chunk <- chunks(lists:seq(1, N), 1000)],
        ok
    end),
    SumAll = lists:sum([I * 7 || I <- lists:seq(1, N)]),
    ?assertEqual({ok, iolist_to_binary(
                        io_lib:format("~p|~p", [N, SumAll]))},
                 nestd_sqlite:query(
                   DbFile, "SELECT count(*), sum(val) FROM t")),
    ?assertEqual({ok, <<"500">>},
                 nestd_sqlite:query(
                   DbFile,
                   "SELECT count(*) FROM t WHERE grp=3")),
    ?assertEqual({ok, <<"4242|2|n-4242|29694">>},
                 nestd_sqlite:query(
                   DbFile, "SELECT * FROM t WHERE id=4242")),
    %% Manual transaction on the pooled connection.
    {ok, _} = nestd_sqlite:query(DbFile, "BEGIN"),
    {ok, _} = nestd_sqlite:query(
                DbFile, "INSERT INTO t VALUES (9999,9,'x',1)"),
    {ok, _} = nestd_sqlite:query(DbFile, "ROLLBACK"),
    ?assertEqual({ok, <<"0">>},
                 nestd_sqlite:query(
                   DbFile,
                   "SELECT count(*) FROM t WHERE id=9999")),
    %% Failing batch: typed error, whole batch rolled back,
    %% pool recovers for the next query.
    ?assertMatch({error, _},
                 nestd_sqlite:exec_batch(
                   DbFile,
                   ["INSERT INTO t VALUES (20001,1,'a',1)",
                    "INSERT INTO t VALUES (1,1,'dup',1)",
                    "INSERT INTO t VALUES (20002,2,'b',2)"])),
    ?assertEqual({ok, <<"0">>},
                 nestd_sqlite:query(
                   DbFile,
                   "SELECT count(*) FROM t WHERE id>=20001")),
    ?assertEqual({ok, integer_to_binary(N)},
                 nestd_sqlite:query(
                   DbFile, "SELECT count(*) FROM t")),
    {ok, _} = nestd_sqlite:exec_batch(
                DbFile, ["DELETE FROM t WHERE grp=0"]),
    SumKept = lists:sum([I * 7 || I <- lists:seq(1, N),
                                  I rem 10 =/= 0]),
    ExpectedAgg = {ok, iolist_to_binary(
                         io_lib:format("4500|~p", [SumKept]))},
    ?assertEqual(ExpectedAgg,
                 nestd_sqlite:query(
                   DbFile, "SELECT count(*), sum(val) FROM t")),
    %% Restart + kill pooled sqlite processes: exact aggregate.
    restart(Dir),
    drop_sql_caches(),
    ?assertEqual(ExpectedAgg,
                 nestd_sqlite:query(
                   DbFile, "SELECT count(*), sum(val) FROM t")),
    {ok, All5} = nestd_sql:select(Db, Table),
    ?assertEqual(length(ExpectedIds), length(All5)),
    %% ---- corrupt nestd_sql base/log: typed, no resurrection
    CDb = "sepa-corrupt",
    ok = nestd_sql:create_table(CDb, "t"),
    {ok, 100} = nestd_sql:insert_batch(
                  CDb, "t", [sql_row(I)
                             || I <- lists:seq(1, 100)]),
    BasePath = filename:join([Dir, "sql", CDb, "base"]),
    {ok, OrigBase} = file:read_file(BasePath),
    Garbage = <<"sep-a-sql-garbage-base">>,
    ok = file:write_file(BasePath, Garbage),
    ?assertMatch({error, {corrupt, _}},
                 nestd_sql:select(CDb, "t")),
    ?assertMatch({error, {corrupt, _}},
                 nestd_sql:insert(CDb, "t", sql_row(999))),
    ?assertEqual({ok, Garbage}, file:read_file(BasePath)),
    ok = file:write_file(BasePath, OrigBase),
    bump_mtime(BasePath, 5),
    {ok, CRows} = nestd_sql:select(CDb, "t"),
    ?assertEqual(lists:seq(1, 100),
                 [maps:get(<<"id">>, R) || R <- CRows]),
    %% Torn log tail: prefix exact, tail truncated, insert
    %% works, restart replays without duplication.
    LogPath = filename:join([Dir, "sql", CDb, "log.bin"]),
    {ok, Fd} = file:open(LogPath, [append, raw, binary]),
    ok = file:write(Fd, <<100:32, 1:32, "partial">>),
    ok = file:close(Fd),
    {ok, CRows2} = nestd_sql:select(CDb, "t"),
    ?assertEqual(100, length(CRows2)),
    ?assertEqual({ok, 101},
                 nestd_sql:insert(CDb, "t", sql_row(101))),
    restart(Dir),
    drop_sql_caches(),
    {ok, CRows3} = nestd_sql:select(CDb, "t"),
    ?assertEqual(lists:seq(1, 101),
                 [maps:get(<<"id">>, R) || R <- CRows3]),
    %% Same-size corrupt base (mtime bumped so the cache stamp
    %% changes): typed, restore brings rows back exactly.
    {ok, OrigBase2} = file:read_file(BasePath),
    SameSize = binary:copy(<<"z">>, byte_size(OrigBase2)),
    ok = file:write_file(BasePath, SameSize),
    bump_mtime(BasePath, 10),
    ?assertMatch({error, {corrupt, _}},
                 nestd_sql:select(CDb, "t")),
    ok = file:write_file(BasePath, OrigBase2),
    bump_mtime(BasePath, 15),
    {ok, CRows4} = nestd_sql:select(CDb, "t"),
    ?assertEqual(lists:seq(1, 101),
                 [maps:get(<<"id">>, R) || R <- CRows4]),
    %% ---- corrupt sqlite file: typed, never silently
    %% recreated as an empty database.
    stop_app(),
    kill_sqlite_pool(),
    _ = file:delete(DbFile ++ "-wal"),
    _ = file:delete(DbFile ++ "-shm"),
    SqlGarbage = binary:copy(<<"not-a-sqlite-db!">>, 64),
    ok = file:write_file(DbFile, SqlGarbage),
    restart(Dir),
    drop_sql_caches(),
    ?assertMatch({error, _},
                 nestd_sqlite:query(
                   DbFile, "SELECT count(*) FROM t")),
    ?assertMatch({error, _},
                 nestd_sqlite:exec_batch(
                   DbFile,
                   ["INSERT INTO t VALUES (1,1,'x',1)"])),
    ?assertEqual({ok, SqlGarbage}, file:read_file(DbFile)),
    ?assertMatch({error, _},
                 nestd_sqlite:query(
                   DbFile, "SELECT count(*) FROM t")),
    %% Operator recovery: removing the corrupt file is the
    %% only way back to a fresh database.
    kill_sqlite_pool(),
    _ = file:delete(DbFile),
    _ = file:delete(DbFile ++ "-wal"),
    _ = file:delete(DbFile ++ "-shm"),
    {ok, _} = nestd_sqlite:exec_batch(
                DbFile, ["CREATE TABLE t(id INTEGER)"]),
    ?assertEqual({ok, <<"0">>},
                 nestd_sqlite:query(
                   DbFile, "SELECT count(*) FROM t")),
    io:format("SEP_COUNT sql PASS rows=~p sqlite_rows=~p "
              "tx=commit/rollback/conflict deletes=610 "
              "restart=ok corrupt=typed total_ms=~p~n",
              [N, N, erlang:monotonic_time(millisecond) - T0]),
    ok.

%% ETS caches owned by the test process survive app restart;
%% drop them to simulate the fresh VM the harness contract
%% gives each run_*.
drop_sql_caches() ->
    case ets:info(nestd_sql_cache) of
        undefined -> ok;
        _ -> ets:delete(nestd_sql_cache), ok
    end,
    kill_sqlite_pool().

kill_sqlite_pool() ->
    case ets:info(nestd_sqlite_pool) of
        undefined -> ok;
        _ ->
            [exit(Pid, kill)
             || {_Key, Pid} <- ets:tab2list(nestd_sqlite_pool),
                is_process_alive(Pid)],
            ets:delete(nestd_sqlite_pool),
            timer:sleep(200),
            ok
    end.

bump_mtime(Path, SecsAhead) ->
    Future = calendar:gregorian_seconds_to_datetime(
               calendar:datetime_to_gregorian_seconds(
                 calendar:universal_time()) + SecsAhead),
    ok = file:change_time(Path, Future),
    ok.
