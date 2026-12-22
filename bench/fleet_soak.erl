%% Fleet soak (v1.2.0, engine only): 3 peer nodes, shared store
%% (SeaweedFS bucket backend when NESTD_BUCKET_ENDPOINT set, else
%% shared local store -- labelled honestly), N cells created
%% across nodes, WS connections held, owner node killed,
%% survivor takeover epoch+1, acked writes verified.
%% Env: NESTD_SOAK_CELLS (10000) NESTD_SOAK_WS (2000)
%%      NESTD_BUCKET_ENDPOINT/BUCKET/ACCESS/SECRET (optional)
-module(fleet_soak).
-export([run/0]).

run() ->
    Cells = env_int("NESTD_SOAK_CELLS", 10000),
    WsN = env_int("NESTD_SOAK_WS", 2000),
    Dir = "/tmp/nestd-soak-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    Backend = backend(),
    io:format("fleet-soak cells=~p ws=~p backend=~p store=~s~n",
              [Cells, WsN, Backend, Dir]),
    {ok, _} = net_kernel:start([list_to_atom("soak_main_" ++ os:getpid()),
                                shortnames]),
    Peers = [start_peer(I, Dir, Backend) || I <- [1, 2, 3]],
    Nodes = [N || {_P, N} <- Peers],
    io:format("nodes up: ~p~n", [Nodes]),
    T0 = now_ms(),
    create_cells(Nodes, Cells),
    CreateMs = now_ms() - T0,
    Resident = lists:sum([length(rpc:call(N, nestd_router,
                                           list_resident, []))
                          || N <- Nodes]),
    io:format("created ~p cells in ~p ms (~p/s), resident=~p~n",
              [Cells, CreateMs, Cells * 1000 div max(1, CreateMs),
               Resident]),
    %% WS load against node1 (parked sockets held open)
    WsPort = 19811,
    {ok, SecretBin} = file:read_file(filename:join(Dir, "operator.secret")),
    Socks = ws_connect(WsPort, WsN, string:trim(SecretBin)),
    io:format("ws connected ~p/~p~n", [length(Socks), WsN]),
    %% Acked write + ownership on owner node (node1)
    Class = "agent", Id = "soak-owner-cell",
    {ok, Epoch1} = rpc:call(hd(Nodes), nestd_fleet, claim_cell,
                            [Class, Id, "soak-node-1"]),
    {ok, acked} = rpc:call(hd(Nodes), nestd_fleet, write_state_proven,
                           [Class, Id, Epoch1, #{count => 42}, acked]),
    io:format("owner epoch=~p acked write ok~n", [Epoch1]),
    %% Kill owner node hard
    {Peer1, Node1} = hd(Peers),
    TKill = now_ms(),
    peer:stop(Peer1),
    io:format("owner node ~p killed~n", [Node1]),
    [gen_tcp:close(S) || S <- Socks],
    %% Survivor takeover: expire + claim epoch+1, verify acked data
    Survivor = lists:nth(2, Nodes),
    {ok, _} = rpc:call(Survivor, nestd_fleet, force_expire_cell,
                       [Class, Id]),
    {ok, Epoch2} = rpc:call(Survivor, nestd_fleet, claim_cell,
                            [Class, Id, "soak-node-2"]),
    TakeoverMs = now_ms() - TKill,
    {ok, Epoch2, #{count := 42}} =
        rpc:call(Survivor, nestd_fleet, read_state_guarded, [Class, Id]),
    %% Sample acked cells on survivors still readable
    %% Partition sample: cells owned by killed node are taken
    %% over (force-expire + claim epoch+1) by a survivor, then
    %% acked state must read back. Cells owned by survivors read
    %% directly. Either way count>=1 must hold for all 100.
    Sample = [begin
                  Ns = [lists:nth(2, Nodes), lists:nth(3, Nodes)],
                  IdS = integer_to_list(I),
                  Res = [rpc:call(N, nestd_router, get_state,
                                  ["soak", IdS]) || N <- Ns],
                  case [R || {ok, _} = R <- Res] of
                      [{ok, St} | _] -> maps:get(count, St);
                      [] ->
                          S2 = hd(Ns),
                          {ok, _} = rpc:call(S2, nestd_fleet,
                                             force_expire_cell,
                                             ["soak", IdS]),
                          {ok, _E} = rpc:call(S2, nestd_fleet,
                                              claim_cell,
                                              ["soak", IdS,
                                               "soak-node-2"]),
                          {ok, St2} = rpc:call(S2, nestd_router,
                                               get_state,
                                               ["soak", IdS]),
                          maps:get(count, St2)
                  end
              end || I <- lists:seq(2, 101)],
    true = lists:all(fun(C) -> C >= 1 end, Sample),
    io:format("takeover epoch ~p -> ~p in ~p ms, acked writes "
              "present, sample 100 cells ok~n",
              [Epoch1, Epoch2, TakeoverMs]),
    [peer:stop(P) || {P, _} <- tl(Peers)],
    io:format("RESULT PASS fleet-soak backend=~p cells=~p ws=~p "
              "create_ms=~p takeover_ms=~p~n",
              [Backend, Cells, length(Socks), CreateMs, TakeoverMs]),
    ok.

backend() ->
    case os:getenv("NESTD_BUCKET_ENDPOINT") of
        false -> local_shared;
        Ep -> {bucket, #{endpoint => Ep,
                         bucket => os:getenv("NESTD_BUCKET", "nestd"),
                         access => os:getenv("NESTD_BUCKET_ACCESS", "nestd"),
                         secret => os:getenv("NESTD_BUCKET_SECRET", ""),
                         region => "us-east-1"}}
    end.

start_peer(I, Dir, Backend) ->
    Name = list_to_atom("soak_peer_" ++ integer_to_list(I) ++ "_" ++
                        os:getpid()),
    {ok, Peer, Node} = peer:start_link(#{name => Name}),
    Ebin = filename:absname("ebin"),
    true = rpc:call(Node, code, add_patha, [Ebin]),
    rpc:call(Node, application, load, [nestd]),
    Set = fun(K, V) -> rpc:call(Node, application, set_env,
                                [nestd, K, V, [{persistent, true}]]) end,
    Set(store_dir, Dir),
    Set(http_port, 19800 + I),
    Set(ws_port, 19800 + I + 10),
    Set(node_id, "soak-node-" ++ integer_to_list(I)),
    case Backend of
        local_shared -> Set(store_backend, local);
        {bucket, Cfg} ->
            Set(store_backend, bucket), Set(bucket_cfg, Cfg)
    end,
    {ok, _} = rpc:call(Node, application, ensure_all_started, [nestd]),
    {Peer, Node}.

create_cells(Nodes, Cells) ->
    Parent = self(), Workers = 30,
    [spawn(fun() ->
               [begin
                    N = lists:nth(1 + (I rem 3), Nodes),
                    {ok, _} = rpc:call(N, nestd_router, send,
                                       ["soak", integer_to_list(I),
                                        <<"hi">>])
                end || I <- lists:seq(1, Cells), I rem Workers =:= W],
               Parent ! {done, W}
           end) || W <- lists:seq(0, Workers - 1)],
    [receive {done, W} -> ok after 300000 -> error(soak_timeout) end
     || W <- lists:seq(0, Workers - 1)],
    ok.

%% Minimal WS client: handshake only, socket held (parked).
ws_connect(Port, N, Secret) ->
    Parent = self(), Workers = 20,
    [spawn(fun() ->
               Socks = [ws_one(Port, I, Secret) || I <- lists:seq(1, N),
                                           I rem Workers =:= W],
               Parent ! {ws, W, [S || {ok, S} <- Socks]}
           end) || W <- lists:seq(0, Workers - 1)],
    lists:append([receive {ws, W, S} -> S
                   after 120000 -> [] end
                  || W <- lists:seq(0, Workers - 1)]).

ws_one(Port, I, Secret) ->
    case gen_tcp:connect("127.0.0.1", Port,
                         [binary, {active, false}, {packet, raw}], 5000) of
        {ok, Sock} ->
            Key = base64:encode(crypto:strong_rand_bytes(16)),
            Path = "/ws/soak/" ++ integer_to_list(I) ++ "?token=" ++ binary_to_list(Secret),
            Req = ["GET ", Path, " HTTP/1.1\r\nHost: 127.0.0.1\r\n",
                   "Upgrade: websocket\r\nConnection: Upgrade\r\n",
                   "Sec-WebSocket-Key: ", Key, "\r\n",
                   "Sec-WebSocket-Version: 13\r\n\r\n"],
            ok = gen_tcp:send(Sock, Req),
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, Resp} ->
                    case binary:match(Resp, <<"101">>) of
                        nomatch -> gen_tcp:close(Sock), error;
                        _ -> {ok, Sock}
                    end;
                _ -> gen_tcp:close(Sock), error
            end;
        _ -> error
    end.

env_int(Name, Def) ->
    case os:getenv(Name) of
        false -> Def;
        V -> case (catch list_to_integer(V)) of
                 I when is_integer(I), I > 0 -> I; _ -> Def end
    end.
now_ms() -> erlang:monotonic_time(millisecond).
