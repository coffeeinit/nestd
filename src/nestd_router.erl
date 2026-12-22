%% Registry + on-demand activation + forwarding. Keys {App,Class,Id}
%% for multi-app isolation; send/3 uses default app. Tracks last
%% access for LRU shed under pressure.
-module(nestd_router).
-behaviour(gen_server).
-export([start_link/0, send/3, send/4, get_state/2, get_state/3,
         peek_state/2,
         list_resident/0, set_alarm/3, shed/2, shed/3, shed_idle/1,
         delete_cell/2, delete_cell/3, gc_dry_run/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
%% v1.1.0 fast path: resident cells are published in a public ETS
%% table; send/get_state go straight to the cell process, skipping
%% the router gen_server hop (which serialised every cell). The
%% router still owns activation/shed/monitoring; a stale ETS entry
%% (cell died) falls back to the router path.
-define(REG, nestd_router_reg).
%% Activation is serialised through this gen_server and each
%% first-touch persists (fsyncs) before replying, so 1000
%% concurrent first-touches legitimately queue for seconds;
%% the 5s default call timeout killed callers mid-queue
%% (SEP-A run_cell). Same bound as nestd_container.
-define(CALL_TIMEOUT, 180000).
send(Class, Id, Msg) -> send("default", Class, Id, Msg).
send(App, Class, Id, Msg) ->
    case lookup({App, Class, Id}) of
        {ok, Pid} ->
            try nestd_cell:message(Pid, Msg)
            catch exit:_ -> gen_server:call(?MODULE, {send, App, Class, Id, Msg}, ?CALL_TIMEOUT) end;
        none -> gen_server:call(?MODULE, {send, App, Class, Id, Msg}, ?CALL_TIMEOUT)
    end.
get_state(Class, Id) -> get_state("default", Class, Id).
get_state(App, Class, Id) ->
    case lookup({App, Class, Id}) of
        {ok, Pid} ->
            try nestd_cell:get_state(Pid)
            catch exit:_ -> gen_server:call(?MODULE, {get_state, App, Class, Id}, ?CALL_TIMEOUT) end;
        none -> gen_server:call(?MODULE, {get_state, App, Class, Id}, ?CALL_TIMEOUT)
    end.
lookup(Key) ->
    case ets:info(?REG) of
        undefined -> none;
        _ -> case ets:lookup(?REG, Key) of
                 [{Key, Pid}] ->
                     case is_process_alive(Pid) of
                         true -> {ok, Pid}; false -> none end;
                 [] -> none
             end
    end.
reg_table() ->
    case ets:info(?REG) of
        undefined ->
            try ets:new(?REG, [named_table, public, set,
                               {read_concurrency, true}])
            catch error:badarg -> ?REG end;
        _ -> ?REG
    end.
%% State without activating: resident or persisted only.
peek_state(Class, Id) ->
    case lookup({"default", Class, Id}) of
        {ok, Pid} -> nestd_cell:get_state(Pid);
        none ->
            case nestd_fleet:read_state_guarded(Class, Id) of
                {ok, _Epoch, S} when is_map(S), is_map_key(count, S),
                                     is_map_key(messages, S) -> {ok, S};
                _ ->
                    Key = "cells/" ++ Class ++ "/" ++ Id ++ "/state",
                    case nestd_store:get(Key) of
                        {ok, _V, S} when is_map(S),
                                         is_map_key(count, S),
                                         is_map_key(messages, S),
                                         is_integer(map_get(count, S)),
                                         is_list(map_get(messages, S)) ->
                            {ok, S};
                        %% Valid term, wrong shape: corrupt,
                        %% never a state the caller trusts.
                        {ok, _V, _WrongShape} ->
                            {error, {corrupt, Key}};
                        not_found -> not_found;
                        {error, _} = E -> E
                    end
            end
    end.
set_alarm(_Class, _Id, Ms) when not is_integer(Ms); Ms < 0 ->
    {error, {invalid_alarm_ms, Ms}};
set_alarm(Class, Id, Ms) -> gen_server:call(?MODULE, {set_alarm, Class, Id, Ms}, ?CALL_TIMEOUT).
list_resident() -> gen_server:call(?MODULE, list, ?CALL_TIMEOUT).
shed(Class, Id) -> shed("default", Class, Id).
shed(App, Class, Id) -> gen_server:call(?MODULE, {shed, {App, Class, Id}}, ?CALL_TIMEOUT).
shed_idle(N) -> gen_server:call(?MODULE, {shed_idle, N}, ?CALL_TIMEOUT).
%% Permanent deletion: shed resident cell, delete state+ownership
%% keys (incl. epoch state) from store. Irreversible.
delete_cell(Class, Id) -> delete_cell("default", Class, Id).
delete_cell(App, Class, Id) ->
    _ = shed(App, Class, Id),
    Prefix = case App of "default" -> "cells/" ++ Class ++ "/" ++ Id;
                         _ -> "apps/" ++ App ++ "/cells/" ++ Class ++ "/" ++ Id end,
    Keys = nestd_store:list(Prefix),
    [nestd_store:delete(K) || K <- Keys],
    _ = (catch nestd_waker:delete_hint(Class, Id)),
    {ok, length(Keys)}.
%% Superseded epoch state keys eligible for GC (dry-run, no delete).
gc_dry_run() ->
    {ok, [K || K <- nestd_store:list("cells"),
               string:find(K, "/epoch-") =/= nomatch]}.

init([]) -> reg_table(), {ok, #{}}.

handle_call({send, App, C, I, Msg}, _From, M) ->
    case ensure({App, C, I}, M) of
        {ok, Pid, M2} ->
            {reply, nestd_cell:message(Pid, Msg), touch({App, C, I}, M2)};
        {error, Reason, M2} -> {reply, {error, Reason}, M2}
    end;
handle_call({get_state, App, C, I}, _From, M) ->
    case ensure({App, C, I}, M) of
        {ok, Pid, M2} ->
            {reply, nestd_cell:get_state(Pid), touch({App, C, I}, M2)};
        {error, Reason, M2} -> {reply, {error, Reason}, M2}
    end;
handle_call({set_alarm, C, I, Ms}, _From, M) ->
    case ensure({"default", C, I}, M) of
        {ok, Pid, M2} ->
            nestd_cell:set_alarm(Pid, Ms), {reply, ok, M2};
        {error, Reason, M2} -> {reply, {error, Reason}, M2}
    end;
handle_call(list, _From, M) ->
    {reply, [{C, I} || {{"default", C, I}, _} <- maps:to_list(M)], M};
handle_call({shed, Key}, _From, M) ->
    case maps:get(Key, M, none) of
        none -> {reply, {ok, 0}, M};
        {Pid, _} -> shed_wait(Pid),
                    case ets:info(?REG) of undefined -> ok;
                        _ -> ets:delete(?REG, Key) end,
                    {reply, {ok, 1}, maps:remove(Key, M)}
    end;
handle_call({shed_idle, N}, _From, M) ->
    Sorted = lists:sort([{Ts, Key} || {Key, {_Pid, Ts}} <- maps:to_list(M)]),
    Victims = lists:sublist(Sorted, N),
    [shed_wait(element(1, maps:get(Key, M))) || {_, Key} <- Victims],
    M2 = lists:foldl(fun({_, Key}, Acc) -> maps:remove(Key, Acc) end, M, Victims),
    {reply, {ok, length(Victims)}, M2}.

%% Shed and wait for terminate-time persist to finish, so
%% delete/GC cannot race a recreating persist.
shed_wait(Pid) ->
    Ref = erlang:monitor(process, Pid),
    nestd_cell:shed(Pid),
    receive {'DOWN', Ref, process, Pid, _} -> ok
    after 5000 -> erlang:demonitor(Ref, [flush]), ok
    end.

handle_cast(_, M) -> {noreply, M}.
handle_info({'DOWN', _Ref, process, Pid, _}, M) ->
    case ets:info(?REG) of
        undefined -> ok;
        _ -> ets:match_delete(?REG, {'_', Pid})
    end,
    {noreply, maps:filter(fun(_, {P, _}) -> P =/= Pid end, M)};
handle_info(_, M) -> {noreply, M}.

ensure(Key = {App, C, I}, M) ->
    case maps:get(Key, M, none) of
        none ->
            %% Cell init claims ownership; owned_by refuses here.
            case nestd_cell:start(App, C, I) of
                {ok, Pid} ->
                    erlang:monitor(process, Pid),
                    reg_table(), ets:insert(?REG, {Key, Pid}),
                    {ok, Pid, M#{Key => {Pid, now_mono()}}};
                {error, {shutdown, {ownership_refused, Reason}}} ->
                    {error, Reason, M};
                {error, {ownership_refused, Reason}} ->
                    {error, Reason, M};
                {error, Reason} -> {error, Reason, M}
            end;
        {Pid, _} -> {ok, Pid, M}
    end.

touch(Key, M) ->
    {Pid, _} = maps:get(Key, M),
    M#{Key := {Pid, now_mono()}}.

now_mono() -> erlang:monotonic_time(millisecond).
