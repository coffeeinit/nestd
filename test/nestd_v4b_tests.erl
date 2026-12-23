-module(nestd_v4b_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
run() ->
    Dir = "/tmp/nestd-v4b-test-" ++ os:getpid() ++ "-" ++ integer_to_list(erlang:system_time(microsecond)),
    application:set_env(nestd, store_dir, Dir, [{persistent,true}]),
    Tests = [worker_pool, worker_crash_isolation, js_worker,
             fleet_simulated, fleet_tcp, fleet_ack_ordering,
             image_build, control_plane,
             ltx_v3_format, kv_replication, bucket_cas_fake_s3,
             fleet_fencing, peer_mtls],
    Results = [begin io:format("test ~p ... ",[T]),
        try ?MODULE:T(), io:format("ok~n"), ok
        catch C:R:St -> io:format("FAIL ~p:~p ~p~n",[C,R,St]), fail end
        end || T <- Tests],
    case lists:member(fail,Results) of
        true -> {error,failures};
        false -> io:format("all ~p v4b tests passed~n",[length(Tests)]), ok end.

worker_pool() ->
    {ok, _} = nestd_worker:start_pool(v4b_pool, 4,
                                        fun(N) -> N * 2 end),
    Results = [nestd_worker:dispatch(v4b_pool, N) ||
               N <- lists:seq(1, 20)],
    ?assertEqual([{ok, N * 2} || N <- lists:seq(1, 20)], Results),
    {ok, Status} = nestd_worker:status(v4b_pool),
    ?assertEqual(20, maps:get(dispatched, Status)),
    ?assertEqual(4, length(maps:get(workers, Status))),
    %% Strict round-robin pool also serves.
    {ok, _} = nestd_worker:start_pool(v4b_rr, 2, fun(N) -> {rr, N} end,
                                        #{strategy => round_robin}),
    ?assertEqual({ok, {rr, 1}}, nestd_worker:dispatch(v4b_rr, 1)),
    ?assertEqual({ok, {rr, 2}}, nestd_worker:dispatch(v4b_rr, 2)),
    ok = nestd_worker:stop_pool(v4b_rr),
    ?assertEqual({error, {pool_not_started, v4b_rr}},
                 nestd_worker:dispatch(v4b_rr, 1)),
    ok = nestd_worker:stop_pool(v4b_pool).

worker_crash_isolation() ->
    Handler = fun(boom) -> error(boom);
                 (N) -> N + 1 end,
    {ok, _} = nestd_worker:start_pool(v4b_crash, 2, Handler),
    {ok, Before} = nestd_worker:workers(v4b_crash),
    {error, {worker_crashed, _}} = nestd_worker:dispatch(v4b_crash, boom),
    %% Pool survives, replacement spawned, work continues.
    timer:sleep(50),
    {ok, After} = nestd_worker:workers(v4b_crash),
    ?assertEqual(2, length(After)),
    ?assert(After =/= Before),
    ?assert(lists:all(fun(P) -> is_process_alive(P) end, After)),
    ?assertEqual({ok, 42}, nestd_worker:dispatch(v4b_crash, 41)),
    {ok, Status} = nestd_worker:status(v4b_crash),
    ?assertEqual(1, maps:get(crashed, Status)),
    ok = nestd_worker:stop_pool(v4b_crash).

js_worker() ->
    {ok, _} = nestd_js_worker:start_link(),
    Contract = #{runtime => node, entry => "index.js",
                 node_shims => [fs, path, http], image => "js-node"},
    ?assertEqual(ok, nestd_js_worker:validate_contract(Contract)),
    ok = nestd_js_worker:register_handler("api", Contract),
    ?assertEqual(["api"], nestd_js_worker:list_handlers()),
    %% No VM exec fun: typed unavailable, no fake JS run.
    {error, {container_unavailable, _}} = nestd_js_worker:dispatch("api", #{}),
    %% Injected exec fun (VM exec interface).
    Exec = fun(C, Req) -> {ok, {maps:get(runtime, C), Req}} end,
    ?assertEqual({ok, {node, ping}},
                 nestd_js_worker:dispatch("api", ping, Exec)),
    %% Registered exec fun path + deno/bun contracts.
    ok = nestd_js_worker:register_handler(
           "edge", #{runtime => deno, entry => "main.mjs",
                     node_shims => []}, Exec),
    ?assertEqual({ok, {deno, ping}},
                 nestd_js_worker:dispatch("edge", ping)),
    ?assertEqual(ok, nestd_js_worker:validate_contract(
                       #{runtime => bun, entry => "app.cjs",
                         node_shims => [buffer]})),
    %% Denied shim + bad runtime/entry rejected.
    ?assertEqual({error, {denied_node_shims, [child_process]}},
                 nestd_js_worker:register_handler(
                   "evil", #{runtime => node, entry => "x.js",
                             node_shims => [fs, child_process]})),
    {error, {invalid_runtime, _}} =
        nestd_js_worker:validate_contract(
          #{runtime => python, entry => "x.js", node_shims => []}),
    {error, {invalid_entry, _}} =
        nestd_js_worker:validate_contract(
          #{runtime => node, entry => "../x.js", node_shims => []}),
    {error, {handler_not_found, _}} =
        nestd_js_worker:dispatch("nope", ping, Exec),
    ok = nestd_js_worker:unregister_handler("api"),
    ok = nestd_js_worker:stop().

fleet_simulated() ->
    Secret = <<"fleet-secret">>,
    LeaderStore = {store, "fleet/sim/leader"},
    FollowerStore = {store, "fleet/sim/follower"},
    {ok, Follower} = nestd_fleet_proof:start_follower(
                       #{id => "f1", store => FollowerStore,
                         secret => Secret}),
    {ok, Leader} = nestd_fleet_proof:start_leader(
                     #{id => "l1", store => LeaderStore, secret => Secret,
                       follower => {pid, Follower}}),
    ?assertEqual({ok, 1}, nestd_fleet_proof:append(Leader, <<"a">>)),
    %% Group commit batch: one ack, consecutive seqs.
    ?assertEqual({ok, [2, 3, 4]},
                 nestd_fleet_proof:append_batch(
                   Leader, [<<"b">>, <<"c">>, <<"d">>])),
    Expected = [{1, <<"a">>}, {2, <<"b">>}, {3, <<"c">>}, {4, <<"d">>}],
    ?assertEqual(Expected, nestd_fleet_proof:read_log(LeaderStore)),
    ?assertEqual(Expected, nestd_fleet_proof:read_log(FollowerStore)),
    %% Wrong-secret leader: follower rejects, caller not acked.
    {ok, BadLeader} = nestd_fleet_proof:start_leader(
                        #{id => "bad", store => {store, "fleet/sim/bad"},
                          secret => <<"wrong">>,
                          follower => {pid, Follower}}),
    {error, {follower_ack_failed, bad_signature}} =
        nestd_fleet_proof:append(BadLeader, <<"x">>),
    ?assertEqual(Expected, nestd_fleet_proof:read_log(FollowerStore)),
    ok = nestd_fleet_proof:stop(BadLeader),
    ok = nestd_fleet_proof:stop(Leader),
    ok = nestd_fleet_proof:stop(Follower).

fleet_tcp() ->
    Secret = <<"tcp-secret">>,
    Base = "/tmp/nestd-v4b-fleet-" ++ os:getpid() ++ "-" ++
           integer_to_list(erlang:system_time(microsecond)),
    LeaderStore = {dir, Base ++ "/leader"},
    FollowerStore = {dir, Base ++ "/follower"},
    {ok, Follower, Port} = nestd_fleet_proof:start_tcp_follower(
                             #{id => "tf1", store => FollowerStore,
                               secret => Secret, port => 0}),
    ?assert(Port > 0),
    {ok, Leader} = nestd_fleet_proof:start_leader(
                     #{id => "tl1", store => LeaderStore, secret => Secret,
                       follower => {tcp, "127.0.0.1", Port}}),
    ?assertEqual({ok, 1}, nestd_fleet_proof:append(
                            Leader, #{op => put, key => <<"k">>})),
    ?assertEqual({ok, [2, 3]},
                 nestd_fleet_proof:append_batch(Leader, [<<"y">>, <<"z">>])),
    Expected = [{1, #{op => put, key => <<"k">>}},
                {2, <<"y">>}, {3, <<"z">>}],
    ?assertEqual(Expected, nestd_fleet_proof:read_log(LeaderStore)),
    ?assertEqual(Expected, nestd_fleet_proof:read_log(FollowerStore)),
    %% Compressed-ETF record planted in the dir log: skipped
    %% without decode, real log intact.
    BombFile = filename:join([Base, "follower", "log",
                              "000000000099"]),
    ok = file:write_file(
           BombFile,
           term_to_binary({1, #{seq => 99,
                                entry => binary:copy(<<"x">>,
                                                     100000)}},
                          [compressed])),
    ?assertEqual(Expected, nestd_fleet_proof:read_log(FollowerStore)),
    ok = nestd_fleet_proof:stop(Leader),
    ok = nestd_fleet_proof:stop(Follower).

fleet_ack_ordering() ->
    %% Slow follower: append must not return before follower ack.
    Secret = <<"slow-secret">>,
    {ok, Follower} = nestd_fleet_proof:start_follower(
                       #{id => "slow", store => {store, "fleet/slow/f"},
                         secret => Secret, delay_ms => 300}),
    {ok, Leader} = nestd_fleet_proof:start_leader(
                     #{id => "slow-l", store => {store, "fleet/slow/l"},
                       secret => Secret, follower => {pid, Follower}}),
    Self = self(),
    spawn(fun() -> Self ! {appended,
                           nestd_fleet_proof:append(Leader, <<"s">>)}
          end),
    receive {appended, _} -> error(acked_before_follower)
    after 100 -> ok end,
    receive {appended, {ok, 1}} -> ok
    after 3000 -> error(no_ack) end,
    ?assertEqual([{1, <<"s">>}],
                 nestd_fleet_proof:read_log({store, "fleet/slow/f"})),
    ok = nestd_fleet_proof:stop(Leader),
    ok = nestd_fleet_proof:stop(Follower).

image_build() ->
    Text = "from: alpine:3.19\n"
           "packages: curl jq\n"
           "copy: app/ /srv/app\n"
           "run: chmod +x /srv/app/main\n"
           "env: MODE=prod\n"
           "entrypoint: /srv/app/main\n"
           "firewall: deny default\n"
           "firewall: allow pypi.org:443\n"
           "allow: crates.io:443\n",
    {ok, Spec} = nestd_image:parse(Text),
    ?assertEqual("alpine:3.19", maps:get(from, Spec)),
    ?assertEqual(["curl", "jq"], maps:get(packages, Spec)),
    Layers = nestd_image:layers(Spec),
    ?assertEqual([base, packages, copy, run],
                 [maps:get(type, L) || L <- Layers]),
    {ok, Manifest} = nestd_image:bake_manifest(Spec),
    Fw = maps:get(firewall, Manifest),
    ?assertEqual(deny, maps:get(default, Fw)),
    ?assertEqual(deny, maps:get(private, Fw)),
    ?assertEqual([<<"pypi.org:443">>, <<"crates.io:443">>],
                 maps:get(allow, Fw)),
    ?assertEqual(64, byte_size(maps:get(sha256, Manifest))),
    %% Deterministic bake.
    {ok, Manifest2} = nestd_image:bake_manifest(Spec),
    ?assertEqual(Manifest, Manifest2),
    %% Block-list packages form.
    {ok, Spec2} = nestd_image:parse(
                    "from: debian:12\npackages:\n  - curl\n  - jq\n"),
    ?assertEqual(["curl", "jq"], maps:get(packages, Spec2)),
    %% Open firewall variants all rejected.
    {error, {open_firewall, _}} = nestd_image:parse(
        "from: alpine:3.19\nfirewall: allow all\n"),
    {error, {open_firewall, _}} = nestd_image:parse(
        "from: alpine:3.19\nfirewall: default allow\n"),
    {error, {open_firewall, _}} = nestd_image:parse(
        "from: alpine:3.19\nallow: 0.0.0.0:443\n"),
    {error, {open_firewall, _}} = nestd_image:parse(
        "from: alpine:3.19\nallow: 169.254.169.254:80\n"),
    {error, {open_firewall, _}} = nestd_image:parse(
        "from: alpine:3.19\nallow: 10.0.0.5:443\n"),
    {error, {open_firewall, _}} = nestd_image:parse(
        "from: alpine:3.19\nenable_internet: true\n"),
    {error, missing_from} = nestd_image:parse("packages: curl\n"),
    {error, {unknown_directive, _}} = nestd_image:parse(
        "from: alpine:3.19\nfrobnicate: yes\n").

control_plane() ->
    %% OFF by default: no start, no enrol, no phone-home.
    application:unset_env(nestd, control_enabled),
    ?assertEqual(false, nestd_control:enabled()),
    ?assertEqual({error, control_disabled}, nestd_control:start_link()),
    ?assertEqual({error, control_disabled},
                 nestd_control:enrol("node-a", <<"s1">>)),
    %% Explicitly enabled, local only.
    {ok, _} = nestd_control:start_link(
                #{enabled => true, secret => <<"s1">>,
                  heartbeat_timeout_ms => 5000}),
    ?assertEqual({error, bad_secret},
                 nestd_control:enrol("node-a", <<"wrong">>)),
    ok = nestd_control:enrol("node-a", <<"s1">>),
    ok = nestd_control:enrol("node-b", <<"s1">>),
    ok = nestd_control:heartbeat("node-a", <<"s1">>),
    {ok, Presence} = nestd_control:presence(),
    ?assertEqual(2, length(Presence)),
    ?assert(lists:all(fun(P) -> maps:get(online, P) end, Presence)),
    {ok, Nodes} = nestd_control:nodes(),
    ?assertEqual(["node-a", "node-b"], lists:sort(Nodes)),
    %% Remote deploy push lands in store generation for adoption.
    ?assertEqual({ok, 7}, nestd_control:push_deploy("node-a", 7)),
    ?assertEqual({ok, 7}, nestd_control:desired_generation("node-a")),
    ?assertEqual({error, not_enrolled},
                 nestd_control:push_deploy("ghost", 7)),
    %% Rotation: old secret works inside grace, rejected after.
    {ok, <<"s2">>} = nestd_control:rotate_secret(<<"s2">>, 150),
    ok = nestd_control:heartbeat("node-a", <<"s1">>),
    ok = nestd_control:heartbeat("node-a", <<"s2">>),
    timer:sleep(250),
    ?assertEqual({error, secret_rotated},
                 nestd_control:verify_secret(<<"s1">>)),
    ?assertEqual({error, secret_rotated},
                 nestd_control:heartbeat("node-a", <<"s1">>)),
    ok = nestd_control:heartbeat("node-a", <<"s2">>),
    ok = nestd_control:stop(),
    ?assertEqual({error, control_disabled}, nestd_control:presence()).

%% =====================================================================
%% v0.4 slice B: LTX v3, KV replication, bucket CAS vs fake S3,
%% stale-owner fencing, peer mTLS.
%% =====================================================================

ltx_v3_format() ->
    %% CRC-64-ISO check value + chaining.
    ?assertEqual(16#b90956c775a41001, nestd_ltx:crc64(<<"123456789">>)),
    ?assertEqual(nestd_ltx:crc64(<<"123456789">>),
                 nestd_ltx:crc64(<<"456789">>,
                                   nestd_ltx:crc64(<<"123">>))),
    ?assertEqual(0, nestd_ltx:crc64(<<>>)),
    %% LZ4 block roundtrips: empty, tiny, overlapping match,
    %% repetitive (must actually compress), incompressible.
    {ok, <<>>} = nestd_ltx:lz4_decompress(nestd_ltx:lz4_compress(<<>>)),
    {ok, <<"hi">>} =
        nestd_ltx:lz4_decompress(nestd_ltx:lz4_compress(<<"hi">>)),
    Aaaa = binary:copy(<<"a">>, 4096),
    {ok, Aaaa} = nestd_ltx:lz4_decompress(
                   nestd_ltx:lz4_compress(Aaaa), 4096),
    Text = iolist_to_binary(
             lists:duplicate(152, <<"the quick brown fox jumps! ">>)),
    TextPage = binary:part(Text, 0, 4096),
    Compressed = nestd_ltx:lz4_compress(TextPage),
    ?assert(byte_size(Compressed) < 512),
    {ok, TextPage} = nestd_ltx:lz4_decompress(Compressed, 4096),
    Rand = iolist_to_binary(
             [crypto:hash(sha256, <<N:32>>) || N <- lists:seq(1, 128)]),
    {ok, Rand} = nestd_ltx:lz4_decompress(
                   nestd_ltx:lz4_compress(Rand), 4096),
    {error, _} = nestd_ltx:lz4_decompress(<<16#f0, 255>>, 4096),
    {error, _} = nestd_ltx:lz4_decompress(Compressed, 100),
    %% Encode: lock page skipped, duplicate pgno last-wins.
    Zero = binary:copy(<<0>>, 4096),
    Lock = nestd_ltx:lock_page(4096),
    ?assertEqual(262145, Lock),
    Opts = #{min_txid => 7, max_txid => 9, commit => 3,
             timestamp_ms => 1700000000000, pre_apply_checksum => 42,
             wal_offset => 32, wal_size => 12345,
             wal_salt1 => 111, wal_salt2 => 222, node_id => 5},
    {ok, File} = nestd_ltx:encode_v3(
                   [{2, TextPage}, {1, Zero}, {1, Aaaa},
                    {3, Rand}, {Lock, Zero}], Opts),
    %% Header structure at fixed offsets.
    <<"LTX1", Flags:32, 4096:32, 3:32, 7:64, 9:64,
      1700000000000:64, 42:64, 32:64, 12345:64,
      111:32, 222:32, 5:64, 0:160, _/binary>> = File,
    ?assert(Flags band 1 =/= 0),          %% some page LZ4
    ?assert(Flags band 2 =/= 0),          %% post checksum verifiable
    {ok, Hdr} = nestd_ltx:header_v3(File),
    ?assertEqual(9, maps:get(max_txid, Hdr)),
    ?assertEqual(222, maps:get(wal_salt2, Hdr)),
    %% First page block at offset 100: pgno 1, LZ4 flag set.
    <<_:100/binary, 1:32, PageFlags:16, _/binary>> = File,
    ?assert(PageFlags band 1 =/= 0),
    %% Trailer: post-apply + file checksum over all before it;
    %% index size sits just before the trailer, zero page-block
    %% terminator just before the index.
    Size = byte_size(File),
    <<Body:(Size - 16)/binary, Post:64, FileCrc:64>> = File,
    ?assertEqual(FileCrc, nestd_ltx:crc64(Body)),
    <<_:(Size - 24)/binary, IndexSize:64, _Trailer:16/binary>> = File,
    IndexStart = Size - 16 - 8 - IndexSize,
    <<0:48>> = binary:part(File, IndexStart - 6, 6),
    ?assert(IndexSize > 0),
    %% Roundtrip.
    {ok, Decoded} = nestd_ltx:decode_v3(File),
    ?assertEqual([{1, Aaaa}, {2, TextPage}, {3, Rand}],
                 maps:get(pages, Decoded)),
    ?assertEqual(Post, maps:get(post_apply_checksum, Decoded)),
    ?assertEqual(Hdr, maps:get(header, Decoded)),
    %% Caller-supplied post checksum: stored verbatim, flag clear.
    {ok, File2} = nestd_ltx:encode_v3(
                    [{1, Zero}], Opts#{post_apply_checksum => 999}),
    {ok, Decoded2} = nestd_ltx:decode_v3(File2),
    ?assertEqual(999, maps:get(post_apply_checksum, Decoded2)),
    ?assertEqual(0, maps:get(flags, maps:get(header, Decoded2)) band 2),
    %% Corruption: flipped page byte -> file checksum mismatch.
    <<Head:200/binary, B, Tail/binary>> = File,
    Corrupt = <<Head/binary, (B bxor 255), Tail/binary>>,
    {error, {file_checksum_mismatch, _, _}} =
        nestd_ltx:decode_v3(Corrupt),
    %% Bad magic (checksum repaired) -> bad_magic.
    <<_:4/binary, Rest/binary>> = File,
    {error, bad_magic} =
        nestd_ltx:decode_v3(fix_ltx_crc(<<"XXXX", Rest/binary>>)),
    %% Index pgno tampered (checksum repaired) -> block mismatch.
    <<PreIndex:IndexStart/binary, _IdxByte, PostIndex/binary>> = File,
    Tampered = <<PreIndex/binary, 9, PostIndex/binary>>,
    {error, {page_block_mismatch, 9, 1}} =
        nestd_ltx:decode_v3(fix_ltx_crc(Tampered)),
    %% Truncation + bad inputs are typed errors, never crashes.
    {error, truncated} = nestd_ltx:decode_v3(<<"LTX1", 1, 2, 3>>),
    {error, {bad_page_sizes, _, 4096}} =
        nestd_ltx:encode_v3([{1, <<"short">>}], #{page_size => 4096}),
    {error, {bad_txid_range, 9, 7}} =
        nestd_ltx:encode_v3([{1, Zero}],
                              #{min_txid => 9, max_txid => 7}),
    {error, {bad_page_size, 1000}} =
        nestd_ltx:encode_v3([], #{page_size => 1000}),
    %% Empty file (no pages) roundtrips.
    {ok, Empty} = nestd_ltx:encode_v3([], #{}),
    {ok, EmptyDecoded} = nestd_ltx:decode_v3(Empty),
    ?assertEqual([], maps:get(pages, EmptyDecoded)),
    %% Legacy encode_pages API unchanged.
    Legacy = nestd_ltx:encode_pages([{1, <<"x">>}, {2, <<"yy">>}]),
    ?assertEqual({ok, [{1, <<"x">>}, {2, <<"yy">>}]},
                 nestd_ltx:decode_pages(Legacy)).

fix_ltx_crc(File) ->
    Size = byte_size(File),
    <<Body:(Size - 16)/binary, Post:64, _OldCrc:64>> = File,
    <<Body/binary, Post:64, (nestd_ltx:crc64(Body)):64>>.

kv_replication() ->
    Src = "v4b-src", Rep = "v4b-rep",
    %% Written before the replicator starts: reconcile on sync.
    ok = nestd_kv:put(Src, "early", <<"e1">>),
    {ok, _} = nestd_kv_repl:start_link(
                #{replicas => [{Src, Rep}], flush_ms => 60000}),
    ok = nestd_kv:put(Src, "a", <<"1">>),
    ok = nestd_kv:put(Src, "b", <<"2">>),
    %% Async: queued, not yet on the replica.
    ?assertEqual(not_found, nestd_kv:get(Rep, "a")),
    {ok, Stats} = nestd_kv_repl:sync(),
    ?assertEqual(0, maps:get(queued, Stats)),
    ?assertEqual({ok, <<"e1">>}, nestd_kv:get(Rep, "early")),
    ?assertEqual({ok, <<"1">>}, nestd_kv:get(Rep, "a")),
    ?assertEqual({ok, <<"2">>}, nestd_kv:get(Rep, "b")),
    %% Overwrite + delete propagate; delete leaves a tombstone.
    ok = nestd_kv:put(Src, "a", <<"1b">>),
    ok = nestd_kv:delete(Src, "b"),
    {ok, _} = nestd_kv_repl:sync(),
    ?assertEqual({ok, <<"1b">>}, nestd_kv:get(Rep, "a")),
    ?assertEqual(not_found, nestd_kv:get(Rep, "b")),
    {ok, tombstone, _DelTs} = nestd_kv:entry(Rep, "b"),
    %% Older version loses against both value and tombstone.
    Old = {1, 0, <<"old-peer">>},
    {stale, _} = nestd_kv_repl:apply_remote(
                   Src, "a", {value, <<"ancient">>, 0}, Old),
    ?assertEqual({ok, <<"1b">>}, nestd_kv:get(Rep, "a")),
    {stale, _} = nestd_kv_repl:apply_remote(
                   Src, "b", {value, <<"zombie">>, 0}, Old),
    ?assertEqual(not_found, nestd_kv:get(Rep, "b")),
    %% Newer remote version wins on the replica (LWW), and a
    %% later reconcile of the older primary write cannot undo it.
    Newer = {erlang:system_time(microsecond) + 100000000, 0,
             <<"peer">>},
    applied = nestd_kv_repl:apply_remote(
                Src, "a", {value, <<"remote">>, 0}, Newer),
    ?assertEqual({ok, <<"remote">>}, nestd_kv:get(Rep, "a")),
    {ok, _} = nestd_kv_repl:sync(),
    ?assertEqual({ok, <<"remote">>}, nestd_kv:get(Rep, "a")),
    ?assertEqual({ok, <<"1b">>}, nestd_kv:get(Src, "a")),
    {error, {no_replica, _}} =
        nestd_kv_repl:apply_remote("nope", "k", tombstone, Newer),
    ok = nestd_kv_repl:stop(),
    ?assertEqual({error, not_started}, nestd_kv_repl:sync()).

bucket_cas_fake_s3() ->
    {Fake, Port} = start_fake_s3_v4b(true),
    Cfg = #{endpoint => "http://127.0.0.1:" ++ integer_to_list(Port),
            bucket => "nestd", access => "ak", secret => "sk",
            region => "us-east-1"},
    %% Full diagnose: create/conflict/read/CAS/stale/delete/gone.
    ?assertEqual({ok, conditional_writes_honoured},
                 nestd_bucket_store:diagnose(Cfg)),
    Key = "cells/agent/b1/own",
    {ok, Etag1} = nestd_bucket_store:claim(Cfg, Key, #{epoch => 1},
                                             none),
    ?assert(is_list(Etag1)),
    ?assertEqual({error, conflict},
                 nestd_bucket_store:claim(Cfg, Key, #{epoch => 2},
                                            none)),
    ?assertEqual({ok, Etag1, #{epoch => 1}},
                 nestd_bucket_store:get(Cfg, Key)),
    ?assertEqual({ok, Etag1}, nestd_s3:head(Cfg, Key)),
    {ok, Etag2} = nestd_bucket_store:put_cas(Cfg, Key, #{epoch => 2},
                                               {etag, Etag1}),
    ?assert(Etag2 =/= Etag1),
    ?assertEqual({error, conflict},
                 nestd_bucket_store:put_cas(Cfg, Key, #{epoch => 3},
                                              {etag, Etag1})),
    %% If-Match against a missing key conflicts, never creates.
    ?assertEqual({error, conflict},
                 nestd_bucket_store:put_cas(Cfg, "cells/agent/zz/own",
                                              #{epoch => 1},
                                              {etag, Etag2})),
    ?assertEqual(not_found,
                 nestd_bucket_store:get(Cfg, "cells/agent/zz/own")),
    ok = nestd_bucket_store:delete(Cfg, Key),
    ?assertEqual(not_found, nestd_bucket_store:get(Cfg, Key)),
    %% Diagnose is repeatable (probe key cleaned up).
    ?assertEqual({ok, conditional_writes_honoured},
                 nestd_bucket_store:diagnose(Cfg)),
    Fake ! stop,
    %% A bucket that ignores conditionals must fail diagnose
    %% loudly at the create-conflict step, not pass.
    {Broken, Port2} = start_fake_s3_v4b(false),
    Cfg2 = Cfg#{endpoint := "http://127.0.0.1:" ++
                             integer_to_list(Port2)},
    {error, {conditional_writes_not_honoured, create_conflict, _}} =
        nestd_bucket_store:diagnose(Cfg2),
    Broken ! stop.

%% Fake S3 honouring (or, with Honour=false, ignoring)
%% If-Match / If-None-Match. ETags change on every write.
start_fake_s3_v4b(Honour) ->
    Parent = self(),
    Pid = spawn(fun() ->
        {ok, Listen} = gen_tcp:listen(0, [binary, {active, false},
                                          {reuseaddr, true},
                                          {packet, raw}]),
        {ok, Port} = inet:port(Listen),
        Parent ! {fake_s3_v4b_port, self(), Port},
        fake_s3_v4b_loop(Listen, #{}, Honour, 0)
    end),
    receive {fake_s3_v4b_port, Pid, Port} -> {Pid, Port}
    after 5000 -> error(fake_s3_start_timeout) end.

fake_s3_v4b_loop(Listen, Objects, Honour, Seq) ->
    receive stop -> gen_tcp:close(Listen), ok
    after 0 ->
        case gen_tcp:accept(Listen, 200) of
            {ok, Sock} ->
                {Objects2, Seq2} =
                    fake_s3_v4b_conn(Sock, Objects, Honour, Seq),
                fake_s3_v4b_loop(Listen, Objects2, Honour, Seq2);
            {error, timeout} ->
                fake_s3_v4b_loop(Listen, Objects, Honour, Seq);
            {error, _} -> ok
        end
    end.

fake_s3_v4b_conn(Sock, Objects, Honour, Seq) ->
    Result = case recv_http_v4b(Sock, <<>>) of
        {ok, Method, Path, Headers, Body} ->
            Key = fake_s3_v4b_key(Path),
            {Code, ETag, RespBody, Objects2, Seq2} =
                fake_s3_v4b_handle(Method, Key, Headers, Body,
                                   Objects, Honour, Seq),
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

fake_s3_v4b_key(Path) ->
    case string:split(Path, "/", all) of
        ["" , _Bucket | Rest] -> string:join(Rest, "/");
        _ -> Path
    end.

fake_s3_v4b_handle(Method, Key, Headers, Body, Objects, Honour, Seq) ->
    %% Signed requests only: an unsigned request is a client bug.
    case maps:is_key("authorization", Headers) of
        false -> {403, none, <<>>, Objects, Seq};
        true -> fake_s3_v4b_op(Method, Key, Headers, Body,
                               Objects, Honour, Seq)
    end.

fake_s3_v4b_op("PUT", Key, Headers, Body, Objects, Honour, Seq) ->
    Existing = maps:get(Key, Objects, none),
    Conflict = Honour andalso
        ((maps:get("if-none-match", Headers, none) =:= "*" andalso
          Existing =/= none) orelse
         (case maps:get("if-match", Headers, none) of
              none -> false;
              Wanted -> Existing =:= none orelse
                        element(1, Existing) =/= Wanted
          end)),
    case Conflict of
        true -> {412, none, <<>>, Objects, Seq};
        false ->
            Seq2 = Seq + 1,
            ETag = "\"v" ++ integer_to_list(Seq2) ++ "-" ++
                   fake_s3_v4b_md5(Body) ++ "\"",
            {200, ETag, <<>>, Objects#{Key => {ETag, Body}}, Seq2}
    end;
fake_s3_v4b_op("GET", Key, _Headers, _Body, Objects, _Honour, Seq) ->
    case maps:get(Key, Objects, none) of
        none -> {404, none, <<>>, Objects, Seq};
        {ETag, Body} -> {200, ETag, Body, Objects, Seq}
    end;
fake_s3_v4b_op("HEAD", Key, _Headers, _Body, Objects, _Honour, Seq) ->
    case maps:get(Key, Objects, none) of
        none -> {404, none, <<>>, Objects, Seq};
        {ETag, _Stored} -> {200, ETag, <<>>, Objects, Seq}
    end;
fake_s3_v4b_op("DELETE", Key, _Headers, _Body, Objects, _Honour, Seq) ->
    {204, none, <<>>, maps:remove(Key, Objects), Seq};
fake_s3_v4b_op(_Method, _Key, _Headers, _Body, Objects, _Honour, Seq) ->
    {405, none, <<>>, Objects, Seq}.

fake_s3_v4b_md5(Body) ->
    lists:flatten([io_lib:format("~2.16.0b", [B])
                   || <<B>> <= crypto:hash(md5, Body)]).

recv_http_v4b(Sock, Acc) ->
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
            case recv_http_body_v4b(Sock, BodySoFar, Len) of
                {ok, Body} ->
                    {ok, binary_to_list(Method), binary_to_list(Path),
                     Headers, Body};
                E -> E
            end;
        _ ->
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, Data} -> recv_http_v4b(Sock, <<Acc/binary,
                                                    Data/binary>>);
                E -> E
            end
    end.

recv_http_body_v4b(_Sock, Body, Len) when byte_size(Body) >= Len ->
    {ok, binary:part(Body, 0, Len)};
recv_http_body_v4b(Sock, Body, Len) ->
    case gen_tcp:recv(Sock, Len - byte_size(Body), 5000) of
        {ok, Data} -> recv_http_body_v4b(Sock, <<Body/binary,
                                                 Data/binary>>, Len);
        E -> E
    end.

fleet_fencing() ->
    Class = "agent", Id = "fence1",
    ?assertEqual({error, no_owner},
                 nestd_fleet:write_state_guarded(Class, Id, 1, x)),
    {ok, 1} = nestd_fleet:claim_cell(Class, Id, "nodeA"),
    application:set_env(nestd, node_id, "nodeA", [{persistent, true}]),
    {ok, Key1} = nestd_fleet:write_state_guarded(
                   Class, Id, 1, #{count => 1}),
    ?assert(string:find(Key1, "/epoch-1/state") =/= nomatch),
    ?assertEqual({ok, 1, #{count => 1}},
                 nestd_fleet:read_state_guarded(Class, Id)),
    {error, {unknown_epoch, 99, 1}} =
        nestd_fleet:write_state_guarded(Class, Id, 99, #{count => 99}),
    %% Takeover: epoch 2. Stale epoch-1 writer fenced; acked
    %% epoch-1 state carries to new owner (v1.2.0), stale 666 not.
    {ok, _} = nestd_fleet:force_expire_cell(Class, Id),
    {ok, 2} = nestd_fleet:claim_cell(Class, Id, "nodeB"),
    application:set_env(nestd, node_id, "nodeB", [{persistent, true}]),
    ?assertEqual({error, {stale_epoch, 1, 2}},
                 nestd_fleet:write_state_guarded(
                   Class, Id, 1, #{count => 666})),
    ?assertEqual({ok, 2, #{count => 1}},
                 nestd_fleet:read_state_guarded(Class, Id)),
    {ok, Key2} = nestd_fleet:write_state_guarded(
                   Class, Id, 2, #{count => 2}),
    ?assert(string:find(Key2, "/epoch-2/state") =/= nomatch),
    ?assertEqual({ok, 2, #{count => 2}},
                 nestd_fleet:read_state_guarded(Class, Id)),
    %% Stale write still rejected after the new owner wrote.
    ?assertEqual({error, {stale_epoch, 1, 2}},
                 nestd_fleet:write_state_guarded(
                   Class, Id, 1, #{count => 667})),
    ?assertEqual({ok, 2, #{count => 2}},
                 nestd_fleet:read_state_guarded(Class, Id)).

peer_mtls() ->
    case os:find_executable("openssl") of
        false ->
            io:format("[skip: openssl_not_found] ", []), ok;
        Openssl -> peer_mtls_with_openssl(Openssl)
    end.

peer_mtls_with_openssl(Openssl) ->
    Dir = "/tmp/nestd-v4b-mtls-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:unique_integer([positive])),
    ok = filelib:ensure_dir(filename:join(Dir, "dummy")),
    Ext = filename:join(Dir, "leaf.ext"),
    ok = file:write_file(
           Ext, "subjectAltName=DNS:localhost,IP:127.0.0.1\n"
                "basicConstraints=critical,CA:FALSE\n"
                "keyUsage=critical,digitalSignature,keyEncipherment\n"
                "extendedKeyUsage=serverAuth,clientAuth\n"),
    MkCa = fun(Name) ->
               run_openssl(Openssl,
                   ["req", "-x509", "-newkey", "rsa:2048",
                    "-keyout", filename:join(Dir, Name ++ "-ca-key.pem"),
                    "-out", filename:join(Dir, Name ++ "-ca.pem"),
                    "-days", "2", "-nodes", "-subj", "/CN=" ++ Name ++ "-ca",
                    "-addext", "basicConstraints=critical,CA:TRUE",
                    "-addext", "keyUsage=critical,keyCertSign,cRLSign"])
           end,
    MkLeaf = fun(Name, Ca) ->
                 run_openssl(Openssl,
                     ["req", "-newkey", "rsa:2048",
                      "-keyout", filename:join(Dir, Name ++ "-key.pem"),
                      "-out", filename:join(Dir, Name ++ ".csr"),
                      "-nodes", "-subj", "/CN=localhost"]),
                 run_openssl(Openssl,
                     ["x509", "-req",
                      "-in", filename:join(Dir, Name ++ ".csr"),
                      "-CA", filename:join(Dir, Ca ++ "-ca.pem"),
                      "-CAkey", filename:join(Dir, Ca ++ "-ca-key.pem"),
                      "-CAcreateserial",
                      "-out", filename:join(Dir, Name ++ "-cert.pem"),
                      "-days", "2", "-extfile", Ext])
             end,
    MkCa("a"), MkCa("b"),
    MkLeaf("srv", "a"), MkLeaf("cli", "a"), MkLeaf("rogue", "b"),
    F = fun(Name) -> filename:join(Dir, Name) end,
    Secret = <<"v4b-peer-secret">>,
    Handler = fun({echo, X}) -> {echoed, X} end,
    {ok, Server, Port} = nestd_peer_tls:start_link(
                           #{port => 0, certfile => F("srv-cert.pem"),
                             keyfile => F("srv-key.pem"),
                             cacertfile => F("a-ca.pem"),
                             secret => Secret, handler => Handler}),
    ?assertEqual(Port, nestd_peer_tls:port(Server)),
    Addr = {"127.0.0.1", Port},
    Good = #{certfile => F("cli-cert.pem"), keyfile => F("cli-key.pem"),
             cacertfile => F("a-ca.pem"), secret => Secret,
             server_name => "localhost"},
    ?assertEqual({ok, {echoed, hello}},
                 nestd_peer_tls:forward(Addr, Good, {echo, hello})),
    %% Valid cert, wrong HMAC secret: rejected inside TLS.
    ?assertEqual({error, bad_signature},
                 nestd_peer_tls:forward(
                   Addr, Good#{secret := <<"wrong">>}, {echo, hello})),
    %% No client certificate: rejected.
    NoCert = maps:without([certfile, keyfile], Good),
    {error, _} = nestd_peer_tls:forward(Addr, NoCert, {echo, hello}),
    %% Certificate from an untrusted CA: rejected.
    Rogue = Good#{certfile := F("rogue-cert.pem"),
                  keyfile := F("rogue-key.pem")},
    {error, _} = nestd_peer_tls:forward(Addr, Rogue, {echo, hello}),
    %% Client trusting the wrong CA rejects the server.
    WrongCa = Good#{cacertfile := F("b-ca.pem")},
    {error, _} = nestd_peer_tls:forward(Addr, WrongCa, {echo, hello}),
    %% Authenticated TLS, unauthenticated compressed-ETF
    %% frame inside it: rejected from the raw header without
    %% decode, server unharmed.
    Bomb = term_to_binary(binary:copy(<<"x">>, 100000),
                          [compressed]),
    {ok, Ssl} = ssl:connect(
                  "127.0.0.1", Port,
                  [binary, {active, false},
                   {certfile, F("cli-cert.pem")},
                   {keyfile, F("cli-key.pem")},
                   {cacertfile, F("a-ca.pem")},
                   {verify, verify_peer},
                   {server_name_indication, "localhost"}],
                  10000),
    ok = ssl:send(Ssl, <<(byte_size(Bomb)):32, Bomb/binary>>),
    {ok, <<ReplyLen:32>>} = ssl:recv(Ssl, 4, 10000),
    {ok, _Reply} = ssl:recv(Ssl, ReplyLen, 10000),
    ssl:close(Ssl),
    %% Server unharmed by the rejected attempts.
    ?assertEqual({ok, {echoed, again}},
                 nestd_peer_tls:forward(Addr, Good, {echo, again})),
    ok = nestd_peer_tls:stop(Server).

run_openssl(Openssl, Args) ->
    Port = open_port({spawn_executable, Openssl},
                     [{args, Args}, binary, exit_status,
                      stderr_to_stdout]),
    collect_openssl(Port, <<>>).

collect_openssl(Port, Acc) ->
    receive
        {Port, {data, Data}} ->
            collect_openssl(Port, <<Acc/binary, Data/binary>>);
        {Port, {exit_status, 0}} -> ok;
        {Port, {exit_status, Status}} ->
            error({openssl_failed, Status, Acc})
    after 60000 -> error(openssl_timeout)
    end.
