%% Benchmark suite: measured Nestd vs celld published numbers.
%% Every metric is run 3 times; the table shows the median and
%% the individual runs. Honest labels: local single-node, local
%% file store in /tmp, no bucket/fleet on this host, so most
%% rows are not-comparable with celld's published fleet/bucket
%% numbers. Verdict is faster/slower only where the workload is
%% similar and celld published a number; otherwise
%% not-comparable.
-module(nestd_bench).
-export([run/0, wait_loop/0]).
wait_loop() -> receive wake -> ok end.

run() ->
    T0 = erlang:monotonic_time(millisecond),
    Dir = "/tmp/nestd-bench-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    application:load(nestd),
    [application:set_env(nestd, K, V, [{persistent, true}]) ||
        {K, V} <- [{store_dir, Dir}, {http_port, 18790}, {ws_port, 18791},
                   {idle_ms, 600000}, {lease_ttl_ms, 10000},
                   {queue_sync, false}]],
    logger:set_primary_config(level, warning),
    {ok, _} = application:ensure_all_started(nestd),
    {ok, _} = nestd_kv_fast:ensure_started(),
    try report(T0)
    after
        nestd_kv_fast:stop(),
        application:stop(nestd),
        file:del_dir_r(Dir)
    end,
    ok.

report(T0) ->
    {{Y, Mo, D}, {H, Mi, _}} = calendar:local_time(),
    io:format("# Nestd benchmark~n~n"
              "Date ~p-~2..0p-~2..0p ~2..0p:~2..0p local, OTP ~s, "
              "schedulers ~p, single node, local file store (/tmp), "
              "no bucket/fleet. Each metric: 3 runs, median "
              "reported, runs in parentheses.~n~n",
              [Y, Mo, D, H, Mi, erlang:system_info(otp_release),
               erlang:system_info(schedulers_online)]),
    Warm = collect3(fun(_) -> warm_request() end),
    WarmP50 = median([maps:get(p50, W) || W <- Warm]),
    WarmP99 = median([maps:get(p99, W) || W <- Warm]),
    Cold = collect3(fun(_) -> cold_activation() end),
    Spawn = collect3(fun(_) -> cell_spawn() end),
    Ack = collect3(fun(_) -> durable_ack() end),
    Cas50 = collect3(fun(_) -> claimants(50) end),
    Cas500 = collect3(fun(_) -> claimants(500) end),
    QSingle = collect3(fun(_) -> queue_single() end),
    QBatch = collect3(fun(_) -> queue_batch() end),
    QSync = collect3(fun(_) -> queue_sync_single() end),
    Kv = collect3(fun(_) -> kv_single() end),
    KvFast = collect3(fun(_) -> kv_fast_ops() end),
    KvFlush = collect3(fun(_) -> kv_fast_flush() end),
    Sql = collect3(fun(_) -> sql_ops() end),
    SqlBatch = collect3(fun(_) -> sql_batch_ops() end),
    Gate = collect3(fun(_) -> gate_group() end),
    Ws = collect3(fun(_) -> ws_echo() end),
    Snap = collect3(fun(_) -> snapshot() end),
    Ltx = collect3(fun(_) -> ltx_encode() end),
    S3 = collect3(fun(_) -> s3_sign() end),
    Resident = collect3(fun(_) -> resident_memory() end),
    Hib = collect3(fun(_) -> hibernated_memory() end),

    io:format("| Feature | celld published | Nestd measured "
              "(median) | workload | verdict |~n"),
    io:format("|---|---|---|---|---|~n"),
    row("Warm cell request p50 (1000 sends, resident)",
        "1.1 ms",
        ms_runs(WarmP50, [maps:get(p50, W) || W <- Warm]),
        "not-comparable: resident request, local fsync store vs celld bucket/isolate",
        "not-comparable"),
    row("Warm cell request p99",
        "7 ms",
        ms_runs(WarmP99, [maps:get(p99, W) || W <- Warm]),
        "similar",
        "not-comparable"),
    row("Cold activation p50 (shed, then get_state, 100 cells)",
        "not published", ms_runs(median(Cold), Cold),
        "not-comparable: local state file vs bucket restore",
        "not-comparable"),
    row("Cell spawn (first send, fresh cell, 300/run)",
        "not published", ops_runs(median(Spawn), Spawn, "spawns/s"),
        "not-comparable", "not-comparable"),
    row("Resident density (1000 resident cells)",
        "1000 resident / 8 GB node",
        io_lib:format("1000 cells, ~.1f MB proc mem, ~p B/cell (runs ~s)",
                      [median(Resident) * 1000 / 1048576,
                       round(median(Resident)),
                       runs_str([round(R) || R <- Resident])]),
        "not-comparable: BEAM process mem only, no VM/SQLite page cache",
        "not-comparable"),
    row("Hibernated memory (100k hibernated procs)",
        "inactive ~zero (bucket bytes)",
        io_lib:format("~p B/proc (runs ~s)",
                      [round(median(Hib)),
                       runs_str([round(R) || R <- Hib])]),
        "not-comparable: hibernated BEAM proc vs evicted isolate",
        "not-comparable"),
    row("Durable local ack p50 (store put, fsync tmp+dir)",
        "bucket ack ~600 ms, fleet ~25 ms",
        ms_runs(median(Ack), Ack),
        "not-comparable: local fsync file ack, not bucket proof",
        "not-comparable"),
    row("CAS claimants 50 (1 cell, distinct nodes)",
        "500 claimants, zero violations",
        cas_str(Cas50),
        "similar, smaller N, local store CAS",
        "not-comparable: no published time"),
    row("CAS claimants 500 (1 cell, distinct nodes)",
        "500 claimants, zero violations",
        cas_str(Cas500),
        "same N, local store CAS vs bucket CAS",
        "not-comparable: no published time"),
    row("Queue single push+pull+ack (append-log, write-acked, no fsync)",
        "not published", ops_runs(median(QSingle), QSingle, "items/s"),
        "not-comparable", "not-comparable"),
    row("Queue batch push_batch+pull_batch+ack_batch (100/batch)",
        "not published", ops_runs(median(QBatch), QBatch, "items/s"),
        "not-comparable", "not-comparable"),
    row("Queue single, queue_sync=true (fsync per op)",
        "not published", ops_runs(median(QSync), QSync, "items/s"),
        "not-comparable: power-loss durable mode",
        "not-comparable"),
    row("KV single put+get (file per key)",
        "not published", ops_runs(median(Kv), Kv, "put+get/s"),
        "not-comparable", "not-comparable"),
    row("KV fast put+get (ETS write-back, async, flush excluded)",
        "not published", ops_runs(median(KvFast), KvFast, "put+get/s"),
        "not-comparable: not durable until flush",
        "not-comparable"),
    row("KV fast put+get+flush (2000 keys, flush included)",
        "not published", ops_runs(median(KvFlush), KvFlush, "put+get/s"),
        "not-comparable: durable at KV file level after flush",
        "not-comparable"),
    row("SQL insert+select (generic table API, 200/run)",
        "not published", ops_runs(median(Sql), Sql, "insert+select/s"),
        "not-comparable", "not-comparable"),
    row("SQL insert_batch+select (500 rows/batch, v1.2.1)",
        "not published", ops_runs(median(SqlBatch), SqlBatch, "rows/s"),
        "not-comparable", "not-comparable"),
    row("Output gate group commit (100 replies, 5ms proof, v1.2.1)",
        "bucket ack ~600 ms, fleet ~25 ms",
        io_lib:format("~p proofs/100 replies, ~.1f ms wall (runs ~s)",
                      [maps:get(proofs, hd(Gate)), median([maps:get(ms, G) || G <- Gate]),
                       runs_str([round(maps:get(ms, G)) || G <- Gate])]),
        "proof coalesced per cell+epoch; local proof fun, not bucket",
        "not-comparable"),
    row("WS echo roundtrip (1 conn, masked frames, state JSON reply)",
        "not published", ops_runs(median(Ws), Ws, "echo/s"),
        "not-comparable", "not-comparable"),
    row("Snapshot pack (4 MiB, zlib+sha256 chunks)",
        "not published",
        mb_runs(median([maps:get(pack, S) || S <- Snap]),
               [maps:get(pack, S) || S <- Snap]),
        "not-comparable", "not-comparable"),
    row("Snapshot unpack (4 MiB, verified)",
        "not published",
        mb_runs(median([maps:get(unpack, S) || S <- Snap]),
               [maps:get(unpack, S) || S <- Snap]),
        "not-comparable", "not-comparable"),
    row("LTX encode (512 pages x 4 KiB, zlib+sha256)",
        "not published",
        ops_runs(median([maps:get(encode, L) || L <- Ltx]),
                 [maps:get(encode, L) || L <- Ltx], "pages/s"),
        "not-comparable", "not-comparable"),
    row("LTX decode (512 pages x 4 KiB, verified)",
        "not published",
        ops_runs(median([maps:get(decode, L) || L <- Ltx]),
                 [maps:get(decode, L) || L <- Ltx], "pages/s"),
        "not-comparable", "not-comparable"),
    row("S3 SigV4 sign (local signing only, no HTTP)",
        "not published", ops_runs(median(S3), S3, "sign/s"),
        "not-comparable", "not-comparable"),
    row("Docker backend start/exec", "not published", "not-measured in this run (see verify-docker.sh)", "not-comparable", "not-measured"),
    row("Fleet (multi-node cells + WS, node loss)",
        "10 nodes, 10k cells, 20k WS, 11 s tail after 2-node loss",
        "not-measured in this run (scripts/fleet-soak.sh, see SOAK.md)",
        "not-comparable", "not-comparable"),

    io:format("~n## Before/after optimisation (queue + KV)~n~n"
              "Before: single-run numbers from the previous "
              "BENCHMARK.md on this host class (queue 771-1172 "
              "items/s across v0.2.1/v0.3.0, KV 2645-3443 "
              "put+get/s). After: median of 3 above. Host is "
              "noisy; treat ratios as approximate.~n~n"),
    io:format("| Path | before | after (median) | change | durability |~n"),
    io:format("|---|---|---|---|---|~n"),
    io:format("| Queue single push+pull+ack | 771-1172 items/s | "
              "~p items/s | ~.1f-~.1fx | write-acked append log, "
              "no fsync (same level as old rename, no fsync) |~n",
              [round(median(QSingle)), median(QSingle) / 1172,
               median(QSingle) / 771]),
    io:format("| Queue batch (100/batch) | n/a (no batch push/ack) | "
              "~p items/s | new | one log write per batch op |~n",
              [round(median(QBatch))]),
    io:format("| KV single put+get | 2645-3443/s | ~p/s | "
              "unchanged path (nestd_kv untouched) | file per "
              "key, no fsync |~n", [round(median(Kv))]),
    io:format("| KV fast put+get | n/a | ~p/s | new | ASYNC ETS "
              "write-back, durable only after flush/0 |~n",
              [round(median(KvFast))]),
    io:format("| KV fast put+get+flush | n/a | ~p/s | new | "
              "flush persists via nestd_kv |~n",
              [round(median(KvFlush))]),
    io:format("~nNotes: queue_sync=true row is the power-loss "
              "durable queue mode (fsync per mutation); fsync is "
              "near-free on this host's /tmp, so that row does "
              "not predict fsync cost on real disk. Bench classes "
              
              "source). KV fast "
              "async numbers must not be quoted as durable "
              "throughput; the flush-included row is the durable "
              "comparison. CAS winners must be exactly 1 per run; "
              "any other count is a correctness violation, not a "
              "speed result.~n"),
    io:format("~nBench wall time: ~.1f s. Store dir and resident "
              "cells cleaned up on exit.~n",
              [(erlang:monotonic_time(millisecond) - T0) / 1000]),
    ok.

row(Feature, Published, Measured, Workload, Verdict) ->
    io:format("| ~s | ~s | ~s | ~s | ~s |~n",
              [Feature, Published, Measured, Workload, Verdict]).

collect3(Fun) -> [Fun(I) || I <- lists:seq(1, 3)].
median(Xs) -> lists:nth(2, lists:sort(Xs)).
uniq() -> integer_to_list(erlang:unique_integer([positive])).
pct(Sorted, P) -> lists:nth(max(1, round(length(Sorted) * P)), Sorted).
runs_str(Runs) ->
    string:join([integer_to_list(round(R)) || R <- Runs], "/").
ms_runs(MedianUs, RunsUs) ->
    io_lib:format("~.3f ms (runs ~s)", [MedianUs / 1000,
        string:join([io_lib:format("~.3f", [R / 1000]) || R <- RunsUs],
                    "/")]).
ops_runs(Median, Runs, Unit) ->
    io_lib:format("~p ~s (runs ~s)",
                  [round(Median), Unit, runs_str(Runs)]).
mb_runs(Median, Runs) ->
    io_lib:format("~.1f MB/s (runs ~s)", [Median,
        string:join([io_lib:format("~.1f", [R]) || R <- Runs], "/")]).
cas_str(Runs) ->
    Winners = [maps:get(winners, R) || R <- Runs],
    Times = [maps:get(ms, R) || R <- Runs],
    Bad = lists:sum([maps:get(bad, R) || R <- Runs]),
    case {lists:all(fun(W) -> W =:= 1 end, Winners), Bad} of
        {true, 0} -> ok;
        _ -> error({cas_correctness_violation, Winners, Bad})
    end,
    io_lib:format("winners/run ~s, ~.1f ms median (runs ~s ms), "
                  "~p timeouts/exits",
                  [runs_str(Winners), median(Times),
                   string:join([io_lib:format("~.1f", [T]) || T <- Times],
                               "/"), Bad]).

%% Setup-phase send with retry: nestd_router uses the default
%% 5 s gen_server:call timeout, which host contention (other
%% work on this box) can exceed even though the cell is fine.
%% A timed-out send may still land; retrying the same id is
%% harmless for setup. Timed warm sends are NOT retried.
shed_quiet(Class, Id) ->
    try nestd_router:shed(Class, Id) catch exit:_ -> ok end.

%% Shed in small batches: every shed persists through the
%% store's single global lock; casting hundreds at once makes
%% most of them exceed the lock acquire budget
%% (store_lock_timeout) and kills the router via linked cells.
shed_all(Class, Ids) -> shed_all(Class, Ids, 20).
shed_all(_Class, [], _N) -> ok;
shed_all(Class, Ids, N) ->
    {Batch, Rest} = lists:split(min(N, length(Ids)), Ids),
    [shed_quiet(Class, Id) || Id <- Batch],
    timer:sleep(50),
    shed_all(Class, Rest, N).

send_retry(Class, Id, Msg) -> send_retry(Class, Id, Msg, 5).
send_retry(Class, Id, Msg, 0) -> nestd_router:send(Class, Id, Msg);
send_retry(Class, Id, Msg, N) ->
    try nestd_router:send(Class, Id, Msg) of
        {error, {persist_refused, _}} ->
            timer:sleep(200), send_retry(Class, Id, Msg, N - 1);
        {error, {ownership_refused, _}} ->
            timer:sleep(200), send_retry(Class, Id, Msg, N - 1);
        Other -> Other
    catch exit:_ ->
        timer:sleep(200), send_retry(Class, Id, Msg, N - 1)
    end.

warm_request() ->
    Id = "warm" ++ uniq(),
    {ok, _} = send_retry("bench", Id, <<"x">>),
    Times = [begin {T, _} = timer:tc(fun() ->
                 nestd_router:send("bench", Id, <<"x">>) end), T end
             || _ <- lists:seq(1, 1000)],
    Sorted = lists:sort(Times),
    #{p50 => pct(Sorted, 0.50), p99 => pct(Sorted, 0.99)}.

cold_activation() ->
    Prefix = "cold" ++ uniq() ++ "-",
    Ids = [Prefix ++ integer_to_list(I) || I <- lists:seq(1, 100)],
    [{ok, _} = send_retry("bench", Id, <<"x">>) || Id <- Ids],
    shed_all("bench", Ids),
    timer:sleep(50),
    Times = [begin {T, _} = timer:tc(fun() ->
                 nestd_router:get_state("bench", Id) end), T end
             || Id <- Ids],
    shed_all("bench", Ids),
    pct(lists:sort(Times), 0.50).

cell_spawn() ->
    Prefix = "spawn" ++ uniq() ++ "-",
    N = 300,
    {T, _} = timer:tc(fun() ->
        [{ok, _} = send_retry(
             "bench", Prefix ++ integer_to_list(I), <<"x">>)
         || I <- lists:seq(1, N)]
    end),
    %% Cells left resident; application stop cleans up.
    %% Mass-shed would storm the store lock (see shed_all/2).
    N / (T / 1000000).

resident_memory() ->
    Prefix = "r" ++ uniq() ++ "-",
    N = 1000,
    [{ok, _} = send_retry("benchres", Prefix ++ integer_to_list(I),
                                   <<"x">>)
     || I <- lists:seq(1, N)],
    Pids = [P || {{_App, "benchres", Id}, {P, _}} <-
                     maps:to_list(sys:get_state(nestd_router)),
                 string:prefix(Id, Prefix) =/= nomatch],
    Mem = lists:sum([element(2, process_info(P, memory)) || P <- Pids]),
    %% Left resident across runs (3000 total); app stop cleans.
    Mem / max(1, length(Pids)).

hibernated_memory() ->
    Pids = [spawn(fun() -> receive hibernate ->
                        erlang:hibernate(?MODULE, wait_loop, [])
                    end end)
            || _ <- lists:seq(1, 100000)],
    [P ! hibernate || P <- Pids],
    timer:sleep(300),
    Mem = lists:sum([element(2, process_info(P, memory)) || P <- Pids]),
    [exit(P, kill) || P <- Pids],
    timer:sleep(100),
    Mem / 100000.

durable_ack() ->
    Key = "bench/ack/" ++ uniq(),
    Times = [begin {T, _} = timer:tc(fun() ->
                 nestd_store:put(Key, I) end), T end
             || I <- lists:seq(1, 500)],
    pct(lists:sort(Times), 0.50).

claimants(N) ->
    Parent = self(),
    Id = "contended" ++ uniq(),
    {T, Results} = timer:tc(fun() ->
        [spawn(fun() -> Parent ! {c, (catch nestd_fleet:claim_cell(
            "bench", Id, "n" ++ integer_to_list(I)))} end)
         || I <- lists:seq(1, N)],
        [receive {c, R} -> R after 60000 -> timeout end
         || _ <- lists:seq(1, N)]
    end),
    #{winners => length([1 || {ok, _} <- Results]),
      bad => length([1 || R <- Results,
                          R =:= timeout orelse
                          (is_tuple(R) andalso element(1, R) =:= 'EXIT')]),
      ms => T / 1000}.

queue_single() ->
    Q = "benchq" ++ uniq(),
    N = 5000,
    {T, _} = timer:tc(fun() ->
        [begin {ok, Id} = nestd_queue:push(Q, <<"x">>),
               {ok, Id, _, Tok} = nestd_queue:pull(Q),
               ok = nestd_queue:ack(Q, Id, Tok) end
         || _ <- lists:seq(1, N)]
    end),
    N / (T / 1000000).

queue_batch() ->
    Q = "benchqb" ++ uniq(),
    Batches = 100, Size = 100,
    Bodies = lists:duplicate(Size, <<"x">>),
    {T, _} = timer:tc(fun() ->
        [begin {ok, _Ids} = nestd_queue:push_batch(Q, Bodies),
               {ok, Batch} = nestd_queue:pull_batch(Q, Size),
               Size = length(Batch),
               ok = nestd_queue:ack_batch(
                      Q, [{Id, Tok} || {Id, _, Tok} <- Batch]) end
         || _ <- lists:seq(1, Batches)]
    end),
    (Batches * Size) / (T / 1000000).

queue_sync_single() ->
    application:set_env(nestd, queue_sync, true, [{persistent, true}]),
    try
        Q = "benchqs" ++ uniq(),
        N = 300,
        {T, _} = timer:tc(fun() ->
            [begin {ok, Id} = nestd_queue:push(Q, <<"x">>),
                   {ok, Id, _, Tok} = nestd_queue:pull(Q),
                   ok = nestd_queue:ack(Q, Id, Tok) end
             || _ <- lists:seq(1, N)]
        end),
        N / (T / 1000000)
    after
        application:set_env(nestd, queue_sync, false,
                            [{persistent, true}])
    end.

kv_single() ->
    Ns = "bench" ++ uniq(),
    N = 2000,
    {T, _} = timer:tc(fun() ->
        [begin ok = nestd_kv:put(Ns, "k" ++ integer_to_list(I), <<"v">>),
               {ok, _} = nestd_kv:get(Ns, "k" ++ integer_to_list(I)) end
         || I <- lists:seq(1, N)]
    end),
    N / (T / 1000000).

kv_fast_ops() ->
    Ns = "benchfast" ++ uniq(),
    N = 20000,
    {T, _} = timer:tc(fun() ->
        [begin ok = nestd_kv_fast:put(Ns, "k" ++ integer_to_list(I),
                                        <<"v">>),
               {ok, _} = nestd_kv_fast:get(
                           Ns, "k" ++ integer_to_list(I)) end
         || I <- lists:seq(1, N)]
    end),
    ok = nestd_kv_fast:clear(),
    N / (T / 1000000).

kv_fast_flush() ->
    ok = nestd_kv_fast:clear(),
    Ns = "benchflush" ++ uniq(),
    N = 2000,
    {T, {ok, Persisted}} = timer:tc(fun() ->
        [begin ok = nestd_kv_fast:put(Ns, "k" ++ integer_to_list(I),
                                        <<"v">>),
               {ok, _} = nestd_kv_fast:get(
                           Ns, "k" ++ integer_to_list(I)) end
         || I <- lists:seq(1, N)],
        nestd_kv_fast:flush()
    end),
    N = Persisted,
    N / (T / 1000000).

sql_ops() ->
    Db = "benchdb" ++ uniq(),
    ok = nestd_sql:create_table(Db, "t"),
    N = 200,
    {T, _} = timer:tc(fun() ->
        [begin {ok, _} = nestd_sql:insert(
                    Db, "t", #{id => I, v => <<"x">>}),
               {ok, [_]} = nestd_sql:select(Db, "t", #{id => I}) end
         || I <- lists:seq(1, N)]
    end),
    N / (T / 1000000).

ws_echo() ->
    Port = nestd_ws:port(),
    {ok, Sock} = gen_tcp:connect("127.0.0.1", Port,
                                 [binary, {active, false}, {packet, raw}]),
    Id = "ws" ++ uniq(),
    Key = base64:encode(<<"0123456789abcdef">>),
    Secret = nestd_auth:secret(),
    Req = ["GET /ws/bench/", Id, " HTTP/1.1\r\nHost: 127.0.0.1\r\n",
           "Origin: http://127.0.0.1\r\n",
           "Authorization: Bearer ", Secret, "\r\n",
           "Upgrade: websocket\r\nConnection: Upgrade\r\n",
           "Sec-WebSocket-Key: ", Key, "\r\n",
           "Sec-WebSocket-Version: 13\r\n\r\n"],
    ok = gen_tcp:send(Sock, Req),
    {Head, Buf0} = recv_head(Sock, <<>>),
    true = binary:match(Head, <<"101">>) =/= nomatch,
    N = 500,
    Frame = masked_frame(<<"x">>),
    {T, BufN} = timer:tc(fun() ->
        lists:foldl(fun(_, Buf) ->
            ok = gen_tcp:send(Sock, Frame),
            {_Payload, Rest} = recv_frame(Sock, Buf),
            Rest
        end, Buf0, lists:seq(1, N))
    end),
    _ = BufN,
    gen_tcp:close(Sock),
    shed_quiet("bench", Id),
    N / (T / 1000000).

recv_head(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Rest] -> {Head, Rest};
        _ -> {ok, D} = gen_tcp:recv(Sock, 0, 5000),
             recv_head(Sock, <<Acc/binary, D/binary>>)
    end.

masked_frame(Payload) ->
    Mask = <<1, 2, 3, 4>>,
    Masked = << <<(B bxor binary:at(Mask, I rem 4))>>
                || {I, B} <- lists:enumerate(0, binary_to_list(Payload)) >>,
    <<16#81, (16#80 bor byte_size(Payload)), Mask/binary, Masked/binary>>.

recv_frame(Sock, Buf) ->
    case nestd_ws:decode_frame(Buf) of
        {ok, _Op, Payload, Rest} -> {Payload, Rest};
        incomplete ->
            {ok, D} = gen_tcp:recv(Sock, 0, 5000),
            recv_frame(Sock, <<Buf/binary, D/binary>>)
    end.

snapshot() ->
    Block = binary:copy(<<"nestd-snapshot-">>, 3850),
    Data = << <<I:32, Block/binary>> || I <- lists:seq(1, 64) >>,
    {Tp, Packed} = timer:tc(fun() -> nestd_snap:pack_binary(Data) end),
    {Tu, {ok, Data}} = timer:tc(fun() ->
        nestd_snap:unpack_binary(Packed) end),
    MB = byte_size(Data) / 1048576,
    #{pack => MB / (Tp / 1000000), unpack => MB / (Tu / 1000000)}.

ltx_encode() ->
    Pages = [{I, binary:copy(<<I:32>>, 1024)} || I <- lists:seq(1, 512)],
    {Te, Enc} = timer:tc(fun() -> nestd_ltx:encode_pages(Pages) end),
    {Td, {ok, Pages}} = timer:tc(fun() ->
        nestd_ltx:decode_pages(Enc) end),
    #{encode => 512 / (Te / 1000000), decode => 512 / (Td / 1000000)}.

s3_sign() ->
    Opts = #{method => "PUT", host => "localhost",
             path => "/bucket/key", body => <<"x">>,
             headers => [{"x-amz-date", "20261222T000000Z"}],
             access => "bench-access", secret => "bench-secret",
             region => "us-east-1", service => "s3",
             datetime => "20261222T000000Z"},
    N = 5000,
    {T, _} = timer:tc(fun() ->
        [nestd_s3:sign(Opts) || _ <- lists:seq(1, N)]
    end),
    N / (T / 1000000).

sql_batch_ops() ->
    Db = "benchbatch" ++ integer_to_list(erlang:unique_integer([positive])),
    ok = nestd_sql:create_table(Db, "t"),
    Rows = [#{id => I} || I <- lists:seq(1, 500)],
    T0 = erlang:monotonic_time(microsecond),
    {ok, 500} = nestd_sql:insert_batch(Db, "t", Rows),
    {ok, All} = nestd_sql:select(Db, "t"),
    500 = length(All),
    500 * 1000000 / max(1, erlang:monotonic_time(microsecond) - T0).

gate_group() ->
    {ok, Gate} = nestd_gate:start_link(),
    Counter = counters:new(1, []),
    Opts = #{proof => fun() -> counters:add(Counter, 1, 1),
                               timer:sleep(5), ok end,
             epoch => 1, ownership => fun() -> {ok, 1} end},
    Parent = self(), T0 = erlang:monotonic_time(microsecond),
    [spawn(fun() ->
               {ok, Ref} = nestd_gate:submit_group(Gate, {cell, g, 1}, I, Opts, 2),
               receive {gate_released, Ref, I} -> Parent ! done
               after 10000 -> Parent ! timeout end
           end) || I <- lists:seq(1, 100)],
    [receive done -> ok after 15000 -> error(gate_bench_timeout) end
     || _ <- lists:seq(1, 100)],
    Ms = (erlang:monotonic_time(microsecond) - T0) / 1000,
    ok = nestd_gate:stop(Gate),
    #{proofs => counters:get(Counter, 1), ms => Ms}.
