%% Distributed Erlang routing transport. Transport only: bucket CAS
%% (nestd_fleet epoch/lease) stays the ownership authority; this
%% module never decides ownership, it forwards to the node the
%% fleet record names, or runs locally when this node is owner /
%% no record exists (claim still goes through fleet CAS).
-module(nestd_dist).
-export([nodes/0, ping/1, route_cell/4, authority/0]).
authority() -> bucket_cas.
nodes() ->
    case nestd_features:check(dist) of
        ok -> {ok, [node() | erlang:nodes()]};
        {error,_}=E -> E
    end.
ping(Node) ->
    case nestd_features:check(dist) of
        ok -> case net_adm:ping(Node) of pong -> {ok, pong};
                                          pang -> {error, {unreachable, Node}} end;
        {error,_}=E -> E
    end.
%% route_cell(Class, Id, Msg, Opts): Opts #{owner_node => Node}
%% overrides fleet lookup (tests / operator pin). Remote forward
%% uses rpc to nestd_router:send/3 on the owner node.
route_cell(Class, Id, Msg, Opts) ->
    case nestd_features:check(dist) of
        {error,_}=E -> E;
        ok ->
            Owner = maps:get(owner_node, Opts, fleet_owner_node(Class, Id)),
            case Owner of
                none -> {local, nestd_router:send(Class, Id, Msg)};
                N when N =:= node() -> {local, nestd_router:send(Class, Id, Msg)};
                N ->
                    case rpc:call(N, nestd_router, send, [Class, Id, Msg], 10000) of
                        {badrpc, R} -> {error, {route_failed, N, R}};
                        Res -> {remote, N, Res}
                    end
            end
    end.
fleet_owner_node(Class, Id) ->
    case catch nestd_fleet:owner(Class, Id) of
        {ok, Rec} ->
            case maps:get(node, Rec, none) of
                none -> none;
                Name ->
                    %% fleet node_id is a label; only route if it
                    %% parses as a connected Erlang node name.
                    try list_to_existing_atom(Name) of
                        A -> case lists:member(A, [node()|erlang:nodes()]) of
                                 true -> A; false -> none end
                    catch _:_ -> none end
            end;
        _ -> none
    end.
