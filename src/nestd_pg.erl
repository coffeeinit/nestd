%% pg presence/pubsub cluster (OTP pg scope, cluster-wide when
%% distributed Erlang is connected; local otherwise).
-module(nestd_pg).
-behaviour(gen_server).
-export([start_link/0, join/1, join/2, leave/1, leave/2, members/1,
         presence/1, broadcast/2, scope/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).
scope() -> nestd_pg_scope.
start_link() ->
    case nestd_features:check(pg) of
        ok -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []);
        {error,_}=E -> E
    end.
join(Topic) -> join(Topic, self()).
join(Topic, Pid) ->
    case nestd_features:check(pg) of
        ok -> ensure_scope(), pg:join(scope(), {topic, Topic}, Pid), ok;
        {error,_}=E -> E
    end.
leave(Topic) -> leave(Topic, self()).
leave(Topic, Pid) ->
    case nestd_features:check(pg) of
        ok -> ensure_scope(), pg:leave(scope(), {topic, Topic}, Pid), ok;
        {error,_}=E -> E
    end.
members(Topic) ->
    case nestd_features:check(pg) of
        ok -> ensure_scope(), {ok, pg:get_members(scope(), {topic, Topic})};
        {error,_}=E -> E
    end.
presence(Topic) ->
    case members(Topic) of
        {ok, Pids} -> {ok, lists:usort([node(P) || P <- Pids]), length(Pids)};
        {error,_}=E -> E
    end.
broadcast(Topic, Msg) ->
    case members(Topic) of
        {ok, Pids} -> [P ! {nestd_pg, Topic, Msg} || P <- Pids],
                       {ok, length(Pids)};
        {error,_}=E -> E
    end.
ensure_scope() ->
    case whereis(scope()) of
        undefined ->
            case pg:start(scope()) of {ok,_} -> ok; {error,{already_started,_}} -> ok end;
        _ -> ok
    end.
init([]) -> ensure_scope(), {ok, #{}}.
handle_call(_,_,S) -> {reply, ok, S}.
handle_cast(_,S) -> {noreply, S}.
handle_info(_,S) -> {noreply, S}.
