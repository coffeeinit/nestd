%% Live multi-node helpers + fault-injection scenario (v0.5 B).
%%
%% Real Erlang peer nodes on localhost (OTP peer module, with an
%% erl spawn_executable fallback) sharing one local store dir.
%% Distribution is transport only: ownership authority stays the
%% store CAS + epoch in nestd_fleet, exactly as in bucket mode.
%%
%% run_live_scenario/0,1 is the p43/p83 evidence run:
%%   1. start 2 real peer nodes (distinct OS processes) on a
%%      shared store dir, boot router+fleet env on each;
%%   2. both race to claim one cell: exactly one wins epoch 1,
%%      the loser sees {owned_by, Winner, 1};
%%   3. route cell messages to the owner peer (rpc to its router);
%%      every acked write is persisted in the shared store, plus a
%%      gate-proven guarded state write at epoch 1;
%%   4. SIGKILL the owner peer's OS process (not a graceful stop);
%%   5. survivor claims after lease expiry: epoch 2, a competing
%%      claim is refused, stale epoch-1 writes are fenced;
%%   6. route a new message to the survivor: acked messages from
%%      before the kill are present, count continues.
%% Peers are always cleaned up (kill if graceful stop fails).
%%
%% If distribution cannot start here (no epmd, sandbox blocks
%% listen, peer boot fails) the result is the typed skip
%% {skip, {distribution_unavailable, Reason}} -- callers must not
%% report that as a pass. Assertion failures after peers are up
%% are {error, {scenario_failed, Step, Detail}}, never a skip.
-module(nestd_cluster).
-export([ensure_distribution/0, start_peer/3, stop_peer/1,
         kill_peer/1, peer_alive/1, boot_node/2, route_cell/4,
         run_live_scenario/0, run_live_scenario/1,
         live_fault_injection_cached/0]).

-define(RPC_TIMEOUT, 10000).

%% --- distribution -------------------------------------------------

%% ensure_distribution() -> ok | {error, {distribution_unavailable,_}}
%% Starts this node as nestd_origin_<uniq>@127.0.0.1 (longnames,
%% loopback only) when not already distributed. If epmd is not
%% running (net_kernel nodistribution), starts `epmd -daemon`
%% once and retries; epmd is a shared daemon and is left running.
ensure_distribution() ->
    case node() of
        'nonode@nohost' -> start_distribution(true);
        _ -> ok
    end.

start_distribution(MayStartEpmd) ->
    application:set_env(kernel, inet_dist_use_interface, {127, 0, 0, 1}),
    Name = list_to_atom("nestd_origin_" ++ uniq() ++ "@127.0.0.1"),
    Result = (catch net_kernel:start(Name, #{name_domain => longnames})),
    case {Result, node()} of
        {{ok, _}, Node} when Node =/= 'nonode@nohost' -> ok;
        _ when MayStartEpmd ->
            case start_epmd() of
                ok -> start_distribution(false);
                {error, _} ->
                    {error, {distribution_unavailable,
                             {net_kernel_start_failed, Result}}}
            end;
        _ ->
            {error, {distribution_unavailable,
                     {net_kernel_start_failed, Result}}}
    end.

start_epmd() ->
    case os:find_executable("epmd") of
        false -> {error, epmd_not_found};
        Epmd ->
            Port = open_port({spawn_executable, Epmd},
                             [{args, ["-daemon"]}, exit_status, hide]),
            receive {Port, {exit_status, _}} -> ok
            after 3000 -> ok
            end,
            timer:sleep(200),
            ok
    end.

uniq() ->
    os:getpid() ++ "_" ++
        integer_to_list(erlang:unique_integer([positive])).

ebin_dir() ->
    case code:which(?MODULE) of
        Path when is_list(Path) -> filename:absname(filename:dirname(Path));
        _ -> filename:absname("ebin")
    end.

%% --- peer lifecycle ------------------------------------------------
%% Handle: #{name, node, node_id, os_pid, transport, peer_pid|port,
%%           store_dir}
%% start_peer(BaseName, StoreDir, NodeId)
%%   -> {ok, Handle} | {error, {distribution_unavailable, _}}
start_peer(BaseName, StoreDir, NodeId) ->
    case ensure_distribution() of
        ok ->
            Name = list_to_atom(atom_to_list(BaseName) ++ "_" ++ uniq()),
            case start_peer_transport(Name) of
                {ok, Handle0} ->
                    Handle = Handle0#{node_id => NodeId,
                                       store_dir => StoreDir},
                    case rpc:call(maps:get(node, Handle), ?MODULE,
                                  boot_node, [StoreDir, NodeId],
                                  ?RPC_TIMEOUT) of
                        {ok, _Node, OsPid} ->
                            {ok, Handle#{os_pid => OsPid}};
                        Other ->
                            _ = stop_peer(Handle),
                            {error, {distribution_unavailable,
                                     {peer_boot_failed, Other}}}
                    end;
                {error, _} = E -> E
            end;
        {error, _} = E -> E
    end.

start_peer_transport(Name) ->
    case start_via_peer_module(Name) of
        {ok, _} = Ok -> Ok;
        {error, PeerReason} ->
            case start_via_spawn(Name) of
                {ok, _} = Ok -> Ok;
                {error, SpawnReason} ->
                    {error, {distribution_unavailable,
                             {peer_module, PeerReason,
                              spawn, SpawnReason}}}
            end
    end.

start_via_peer_module(Name) ->
    case code:ensure_loaded(peer) of
        {module, peer} ->
            Opts0 = #{name => Name, wait_boot => 20000,
                      args => ["-pa", ebin_dir(),
                               "-kernel", "inet_dist_use_interface",
                               "{127,0,0,1}"]},
            Opts = case origin_host() of
                       "127.0.0.1" -> Opts0#{host => "127.0.0.1"};
                       _ -> Opts0
                   end,
            case (catch peer:start(Opts)) of
                {ok, Pid, Node} ->
                    {ok, #{name => Name, node => Node,
                           transport => peer_module, peer_pid => Pid}};
                Other -> {error, Other}
            end;
        Other -> {error, {peer_module_unavailable, Other}}
    end.

start_via_spawn(Name) ->
    case os:find_executable("erl") of
        false -> {error, erl_not_found};
        Erl ->
            Node = node_name(Name),
            NameFlag = case is_longnames() of
                           true -> "-name";
                           false -> "-sname"
                       end,
            NodeArg = case is_longnames() of
                          true -> atom_to_list(Node);
                          false -> atom_to_list(Name)
                      end,
            Args = ["-noshell", NameFlag, NodeArg,
                    "-setcookie", atom_to_list(erlang:get_cookie()),
                    "-pa", ebin_dir(),
                    "-kernel", "inet_dist_use_interface", "{127,0,0,1}",
                    "-eval", "receive after infinity -> ok end."],
            Port = open_port({spawn_executable, Erl},
                             [{args, Args}, exit_status, hide]),
            case wait_ping(Node, Port, 20000) of
                ok ->
                    {ok, #{name => Name, node => Node,
                           transport => spawn, port => Port}};
                {error, _} = E ->
                    catch port_close(Port),
                    E
            end
    end.

wait_ping(Node, Port, TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    wait_ping_loop(Node, Port, Deadline).

wait_ping_loop(Node, Port, Deadline) ->
    receive {Port, {exit_status, Status}} ->
                {error, {peer_exited, Status}}
    after 0 ->
        case net_adm:ping(Node) of
            pong -> ok;
            pang ->
                case erlang:monotonic_time(millisecond) < Deadline of
                    true -> timer:sleep(100),
                            wait_ping_loop(Node, Port, Deadline);
                    false -> {error, {peer_ping_timeout, Node}}
                end
        end
    end.

origin_host() ->
    case string:split(atom_to_list(node()), "@") of
        [_, Host] -> Host;
        _ -> "127.0.0.1"
    end.

is_longnames() ->
    Host = origin_host(),
    string:find(Host, ".") =/= nomatch.

node_name(Name) ->
    list_to_atom(atom_to_list(Name) ++ "@" ++ origin_host()).

%% Runs ON the peer (rpc target): point fleet/store at the shared
%% dir, local backend, start the router unlinked from the rpc
%% worker so cell routing survives between rpc calls.
boot_node(StoreDir, NodeId) ->
    application:set_env(nestd, store_dir, StoreDir, [{persistent, true}]),
    application:set_env(nestd, node_id, NodeId, [{persistent, true}]),
    application:set_env(nestd, store_backend, local, [{persistent, true}]),
    application:set_env(nestd, idle_ms, 60000, [{persistent, true}]),
    ok = filelib:ensure_dir(filename:join(StoreDir, "x")),
    case whereis(nestd_router) of
        undefined ->
            {ok, Pid} = nestd_router:start_link(),
            unlink(Pid),
            ok;
        _ -> ok
    end,
    {ok, node(), list_to_integer(os:getpid())}.

peer_alive(#{node := Node}) -> net_adm:ping(Node) =:= pong;
peer_alive(_) -> false.

%% SIGKILL the peer OS process; wait until distribution sees it
%% down. This is the fault injection: no graceful shutdown, no
%% lease release, no state flush beyond what was already acked.
kill_peer(Handle = #{node := Node}) ->
    OsPid = case maps:get(os_pid, Handle, none) of
                none ->
                    case rpc:call(Node, os, getpid, [], 5000) of
                        PidStr when is_list(PidStr) ->
                            list_to_integer(PidStr);
                        _ -> none
                    end;
                Pid -> Pid
            end,
    case OsPid of
        none -> {error, {os_pid_unknown, Node}};
        _ ->
            true = erlang:monitor_node(Node, true),
            ok = os_kill(OsPid, "-9"),
            Result = wait_node_down(Node, 10000),
            erlang:monitor_node(Node, false),
            case Result of
                ok -> {ok, #{killed_os_pid => OsPid, node => Node}};
                {error, _} = E -> E
            end
    end.

os_kill(OsPid, Signal) ->
    case os:find_executable("kill") of
        false ->
            _ = os:cmd("kill " ++ Signal ++ " " ++
                       integer_to_list(OsPid)),
            ok;
        Kill ->
            Port = open_port({spawn_executable, Kill},
                             [{args, [Signal, integer_to_list(OsPid)]},
                              exit_status, hide]),
            receive {Port, {exit_status, _}} -> ok
            after 5000 -> ok
            end
    end.

wait_node_down(Node, TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    wait_node_down_loop(Node, Deadline).

wait_node_down_loop(Node, Deadline) ->
    receive {nodedown, Node} -> ok
    after 100 ->
        case net_adm:ping(Node) of
            pang -> ok;
            pong ->
                case erlang:monotonic_time(millisecond) < Deadline of
                    true -> wait_node_down_loop(Node, Deadline);
                    false -> {error, {node_still_up, Node}}
                end
        end
    end.

%% Idempotent cleanup: graceful stop, then SIGKILL if still up.
stop_peer(Handle = #{node := Node}) ->
    case peer_alive(Handle) of
        true ->
            _ = (catch rpc:call(Node, init, stop, [], 3000)),
            _ = wait_node_down(Node, 5000),
            ok;
        false -> ok
    end,
    case peer_alive(Handle) of
        true -> _ = (catch kill_peer(Handle)), ok;
        false -> ok
    end,
    case maps:get(peer_pid, Handle, none) of
        none -> ok;
        PeerPid -> _ = (catch peer:stop(PeerPid)), ok
    end,
    case maps:get(port, Handle, none) of
        none -> ok;
        Port -> _ = (catch port_close(Port)), ok
    end,
    ok;
stop_peer(_) -> ok.

%% --- routing --------------------------------------------------------
%% route_cell(Handles, Class, Id, Msg)
%%   -> {ok, OwnerNodeId, Epoch, CellResult} | {error, _}
%% Owner is read from the shared store (fleet authority); the
%% message is delivered by rpc to that peer's router.
route_cell(Handles, Class, Id, Msg) ->
    case nestd_fleet:owner(Class, Id) of
        {ok, #{node := OwnerId, epoch := Epoch}} ->
            case [H || H <- Handles,
                       maps:get(node_id, H, none) =:= OwnerId] of
                [Handle | _] ->
                    Node = maps:get(node, Handle),
                    case net_adm:ping(Node) of
                        pong ->
                            case rpc:call(Node, nestd_router, send,
                                          [Class, Id, Msg],
                                          ?RPC_TIMEOUT) of
                                {badrpc, Reason} ->
                                    {error, {route_rpc_failed,
                                             OwnerId, Reason}};
                                Result -> {ok, OwnerId, Epoch, Result}
                            end;
                        pang -> {error, {owner_down, OwnerId, Epoch}}
                    end;
                [] -> {error, {owner_not_in_cluster, OwnerId, Epoch}}
            end;
        not_found -> {error, no_owner};
        {error, _} = E -> E
    end.

%% --- live scenario ---------------------------------------------------
run_live_scenario() -> run_live_scenario(#{}).

%% Opts: #{store_dir => Dir} (default: fresh /tmp dir, removed
%% after; a supplied dir is kept for caller inspection).
%% -> {ok, Evidence} | {skip, {distribution_unavailable, _}}
%%  | {error, {scenario_failed, Step, Detail}}
run_live_scenario(Opts) ->
    SavedDir = application:get_env(nestd, store_dir, none),
    SavedBackend = application:get_env(nestd, store_backend, none),
    {Dir, Created} = case maps:get(store_dir, Opts, none) of
                         none ->
                             D = "/tmp/nestd-cluster-" ++ uniq(),
                             {D, true};
                         D -> {D, false}
                     end,
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    application:set_env(nestd, store_dir, Dir, [{persistent, true}]),
    application:set_env(nestd, store_backend, local, [{persistent, true}]),
    put(nestd_cluster_peers, []),
    try scenario(Dir) of
        Result -> Result
    catch
        throw:{scenario_failed, Step, Detail} ->
            {error, {scenario_failed, Step, Detail}};
        Class:Reason:Stack ->
            {error, {scenario_failed, crashed, {Class, Reason, Stack}}}
    after
        [stop_peer(H) || H <- get(nestd_cluster_peers)],
        erase(nestd_cluster_peers),
        restore_env(store_dir, SavedDir),
        restore_env(store_backend, SavedBackend),
        case Created of
            true -> _ = (catch file:del_dir_r(Dir)), ok;
            false -> ok
        end
    end.

restore_env(Key, none) -> application:unset_env(nestd, Key);
restore_env(Key, Value) ->
    application:set_env(nestd, Key, Value, [{persistent, true}]).

%% Cached for parity p43+p83 in one VM: the scenario really runs
%% once; the second caller reuses that run's evidence.
live_fault_injection_cached() ->
    Key = {?MODULE, live_result},
    case persistent_term:get(Key, none) of
        none ->
            Result = run_live_scenario(),
            persistent_term:put(Key, Result),
            Result;
        Result -> Result
    end.

expect(true, _Step, _Detail) -> ok;
expect(false, Step, Detail) -> throw({scenario_failed, Step, Detail});
expect(Other, Step, Detail) ->
    throw({scenario_failed, Step, {bad_expect, Other, Detail}}).

scenario(Dir) ->
    Suffix = uniq(),
    Class = "agent",
    Id = "live-" ++ Suffix,
    IdA = "node-a-" ++ Suffix,
    IdB = "node-b-" ++ Suffix,
    case start_peer(nestd_peer_a, Dir, IdA) of
        {error, {distribution_unavailable, _} = Reason} ->
            {skip, Reason};
        {ok, A} ->
            put(nestd_cluster_peers, [A]),
            case start_peer(nestd_peer_b, Dir, IdB) of
                {error, {distribution_unavailable, _} = Reason} ->
                    {skip, Reason};
                {ok, B} ->
                    put(nestd_cluster_peers, [A, B]),
                    scenario_peers_up(Dir, Class, Id, A, B)
            end
    end.

scenario_peers_up(Dir, Class, Id, A, B) ->
    Handles = [A, B],
    expect(peer_alive(A) andalso peer_alive(B), peers_up,
           {maps:get(node, A), maps:get(node, B)}),
    expect(maps:get(os_pid, A) =/= maps:get(os_pid, B), peers_up,
           same_os_pid),
    %% Node leases on each peer.
    [{ok, _} = rpc_ok(H, nestd_fleet, acquire_lease,
                      [maps:get(node_id, H), 30000], lease)
     || H <- Handles],
    %% Exactly one owner: concurrent claims from both peers.
    Ttl = 3000,
    Claims = concurrent_claims(Handles, Class, Id, Ttl),
    Winners = [H || {H, {ok, 1}} <- Claims],
    Losers = [{H, R} || {H, R} <- Claims, R =/= {ok, 1}],
    expect(length(Winners) =:= 1, exactly_one_owner, Claims),
    [Owner] = Winners,
    [{Survivor, LoserResult}] = Losers,
    OwnerId = maps:get(node_id, Owner),
    SurvivorId = maps:get(node_id, Survivor),
    expect(LoserResult =:= {error, {owned_by, OwnerId, 1}},
           exactly_one_owner, LoserResult),
    %% Route acked messages to the owner peer.
    {ok, OwnerId, 1, {ok, S1}} =
        route_or_fail(Handles, Class, Id, <<"m1">>),
    expect(maps:get(messages, S1) =:= [<<"m1">>], route_m1, S1),
    {ok, OwnerId, 1, {ok, S2}} =
        route_or_fail(Handles, Class, Id, <<"m2">>),
    expect(maps:get(messages, S2) =:= [<<"m1">>, <<"m2">>] andalso
           maps:get(count, S2) =:= 2, route_m2, S2),
    %% Gate-proven guarded write at epoch 1, executed on owner.
    AckedData = #{acked => [<<"m1">>, <<"m2">>]},
    Proven1 = rpc_ok(Owner, nestd_fleet, write_state_proven,
                     [Class, Id, 1, AckedData, ack1], proven_write_1),
    expect(Proven1 =:= {ok, ack1}, proven_write_1, Proven1),
    %% Renew owner claim so takeover must wait for expiry after
    %% the kill, and confirm survivor still cannot steal it.
    Renew = rpc_ok(Owner, nestd_fleet, claim_cell_ttl,
                   [Class, Id, OwnerId, Ttl], renew_owner),
    expect(Renew =:= {ok, 1}, renew_owner, Renew),
    Steal = rpc_ok(Survivor, nestd_fleet, claim_cell_ttl,
                   [Class, Id, SurvivorId, Ttl], steal_before_kill),
    expect(Steal =:= {error, {owned_by, OwnerId, 1}},
           steal_before_kill, Steal),
    %% Fault injection: SIGKILL owner OS process.
    KillStarted = erlang:monotonic_time(millisecond),
    {ok, KillInfo} = case kill_peer(Owner) of
                         {ok, _} = K -> K;
                         {error, KillErr} ->
                             throw({scenario_failed, kill_owner, KillErr})
                     end,
    expect(not peer_alive(Owner), kill_owner, owner_still_alive),
    expect(peer_alive(Survivor), kill_owner, survivor_down),
    %% Survivor takes over at epoch+1 once the claim expires.
    {TakeoverMs, Attempts} =
        claim_until_takeover(Survivor, Class, Id, SurvivorId,
                             KillStarted, 15000),
    %% Exactly one owner after takeover: competing claim refused,
    %% owner record is the survivor at epoch 2.
    Competitor = nestd_fleet:claim_cell(Class, Id, "node-main-" ++ uniq()),
    expect(Competitor =:= {error, {owned_by, SurvivorId, 2}},
           exactly_one_owner_after, Competitor),
    {ok, OwnerRec} = nestd_fleet:owner(Class, Id),
    expect(maps:get(node, OwnerRec) =:= SurvivorId andalso
           maps:get(epoch, OwnerRec) =:= 2,
           exactly_one_owner_after, OwnerRec),
    %% Stale epoch-1 writer fenced on the survivor.
    Stale = rpc_ok(Survivor, nestd_fleet, write_state_guarded,
                   [Class, Id, 1, #{acked => [<<"zombie">>]}],
                   stale_write),
    expect(Stale =:= {error, {stale_epoch, 1, 2}}, stale_write, Stale),
    %% Acked epoch-1 guarded data survived the kill in the store.
    Epoch1State = nestd_store:get(nestd_fleet:state_key(Class, Id, 1)),
    expect(case Epoch1State of
               {ok, _Ver, {nestd_acked, 1, AckedData}} -> true;
               {ok, _Ver, AckedData} -> true;
               _ -> false
           end, acked_write_present, Epoch1State),
    %% Route to survivor: pre-kill acked messages present, count
    %% continues from the persisted cell state.
    {ok, SurvivorId, 2, {ok, S3}} =
        route_or_fail(Handles, Class, Id, <<"m3">>),
    expect(maps:get(messages, S3) =:=
               [<<"m1">>, <<"m2">>, <<"m3">>] andalso
           maps:get(count, S3) =:= 3, acked_messages_present, S3),
    %% Survivor gate-proven write at epoch 2.
    Acked2 = #{acked => [<<"m1">>, <<"m2">>, <<"m3">>]},
    Proven2 = rpc_ok(Survivor, nestd_fleet, write_state_proven,
                     [Class, Id, 2, Acked2, ack2], proven_write_2),
    expect(Proven2 =:= {ok, ack2}, proven_write_2, Proven2),
    ReadBack = rpc_ok(Survivor, nestd_fleet, read_state_guarded,
                      [Class, Id], read_state_2),
    expect(ReadBack =:= {ok, 2, Acked2}, read_state_2, ReadBack),
    {ok, #{transport => maps:get(transport, Owner),
           store_dir => Dir,
           class => Class, id => Id,
           owner_node => maps:get(node, Owner),
           owner_id => OwnerId,
           owner_os_pid => maps:get(os_pid, Owner),
           killed_os_pid => maps:get(killed_os_pid, KillInfo),
           survivor_node => maps:get(node, Survivor),
           survivor_id => SurvivorId,
           survivor_os_pid => maps:get(os_pid, Survivor),
           epoch_before => 1, epoch_after => 2,
           takeover_wait_ms => TakeoverMs,
           takeover_attempts => Attempts,
           acked_messages => [<<"m1">>, <<"m2">>],
           messages_after_takeover => maps:get(messages, S3),
           competitor_result => Competitor,
           stale_write_result => Stale,
           ran_at_ms => erlang:system_time(millisecond)}}.

rpc_ok(Handle, Mod, Fun, Args, Step) ->
    Node = maps:get(node, Handle),
    case rpc:call(Node, Mod, Fun, Args, ?RPC_TIMEOUT) of
        {badrpc, Reason} ->
            throw({scenario_failed, Step, {badrpc, Node, Reason}});
        Result -> Result
    end.

route_or_fail(Handles, Class, Id, Msg) ->
    case route_cell(Handles, Class, Id, Msg) of
        {ok, _, _, _} = Ok -> Ok;
        {error, Reason} ->
            throw({scenario_failed, route, {Msg, Reason}})
    end.

concurrent_claims(Handles, Class, Id, Ttl) ->
    Parent = self(),
    [spawn(fun() ->
               R = rpc:call(maps:get(node, H), nestd_fleet,
                            claim_cell_ttl,
                            [Class, Id, maps:get(node_id, H), Ttl],
                            ?RPC_TIMEOUT),
               Parent ! {claim_result, H, R}
           end) || H <- Handles],
    [receive {claim_result, H, R} -> {H, R}
     after ?RPC_TIMEOUT ->
         throw({scenario_failed, exactly_one_owner, claim_timeout})
     end || _ <- Handles].

claim_until_takeover(Survivor, Class, Id, SurvivorId,
                     KillStarted, TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    claim_until_takeover_loop(Survivor, Class, Id, SurvivorId,
                              KillStarted, Deadline, 0).

claim_until_takeover_loop(Survivor, Class, Id, SurvivorId,
                          KillStarted, Deadline, Attempts) ->
    Result = rpc_ok(Survivor, nestd_fleet, claim_cell_ttl,
                    [Class, Id, SurvivorId, 30000], takeover),
    case Result of
        {ok, 2} ->
            {erlang:monotonic_time(millisecond) - KillStarted,
             Attempts + 1};
        {error, {owned_by, _OwnerId, 1}} ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true ->
                    timer:sleep(100),
                    claim_until_takeover_loop(
                      Survivor, Class, Id, SurvivorId,
                      KillStarted, Deadline, Attempts + 1);
                false ->
                    throw({scenario_failed, takeover,
                           {timeout, Attempts}})
            end;
        Other ->
            throw({scenario_failed, takeover, Other})
    end.
