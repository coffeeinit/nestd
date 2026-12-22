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
send(Class, Id, Msg) -> send("default", Class, Id, Msg).
send(App, Class, Id, Msg) ->
    case lookup({App, Class, Id}) of
        {ok, Pid} ->
            try nestd_cell:message(Pid, Msg)
            catch exit:_ -> gen_server:call(?MODULE, {send, App, Class, Id, Msg}) end;
        none -> gen_server:call(?MODULE, {send, App, Class, Id, Msg})
    end.
get_state(Class, Id) -> get_state("default", Class, Id).
get_state(App, Class, Id) ->
    case lookup({App, Class, Id}) of
        {ok, Pid} ->
            try nestd_cell:get_state(Pid)
            catch exit:_ -> gen_server:call(?MODULE, {get_state, App, Class, Id}) end;
        none -> gen_server:call(?MODULE, {get_state, App, Class, Id})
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
            Key = "cells/" ++ Class ++ "/" ++ Id ++ "/state",
            case nestd_store:get(Key) of
                {ok, _V, S} -> {ok, S};
                not_found -> not_found
            end
    end.
set_alarm(Class, Id, Ms) -> gen_server:call(?MODULE, {set_alarm, Class, Id, Ms}).
list_resident() -> gen_server:call(?MODULE, list).
shed(Class, Id) -> shed("default", Class, Id).
shed(App, Class, Id) -> gen_server:call(?MODULE, {shed, {App, Class, Id}}).
shed_idle(N) -> gen_server:call(?MODULE, {shed_idle, N}).
%% Permanent deletion: shed resident cell, delete state+ownership
%% keys (incl. epoch state) from store. Irreversible.
delete_cell(Class, Id) -> delete_cell("default", Class, Id).
delete_cell(App, Class, Id) ->
    _ = shed(App, Class, Id),
    Prefix = case App of "default" -> "cells/" ++ Class ++ "/" ++ Id;
                         _ -> "apps/" ++ App ++ "/cells/" ++ Class ++ "/" ++ Id end,
    Keys = nestd_store:list(Prefix),
    [nestd_store:delete(K) || K <- Keys],
    {ok, length(Keys)}.
%% Superseded epoch state keys eligible for GC (dry-run, no delete).
gc_dry_run() ->
    {ok, [K || K <- nestd_store:list("cells"),
               string:find(K, "/epoch-") =/= nomatch]}.

init([]) -> reg_table(), {ok, #{}}.

handle_call({send, App, C, I, Msg}, _From, M) ->
    {Pid, M2} = ensure({App, C, I}, M),
    {reply, nestd_cell:message(Pid, Msg), touch({App, C, I}, M2)};
handle_call({get_state, App, C, I}, _From, M) ->
    {Pid, M2} = ensure({App, C, I}, M),
    {reply, nestd_cell:get_state(Pid), touch({App, C, I}, M2)};
handle_call({set_alarm, C, I, Ms}, _From, M) ->
    {Pid, M2} = ensure({"default", C, I}, M),
    nestd_cell:set_alarm(Pid, Ms), {reply, ok, M2};
handle_call(list, _From, M) ->
    {reply, [{C, I} || {{"default", C, I}, _} <- maps:to_list(M)], M};
handle_call({shed, Key}, _From, M) ->
    case maps:get(Key, M, none) of
        none -> {reply, {ok, 0}, M};
        {Pid, _} -> nestd_cell:shed(Pid),
                    case ets:info(?REG) of undefined -> ok;
                        _ -> ets:delete(?REG, Key) end,
                    {reply, {ok, 1}, maps:remove(Key, M)}
    end;
handle_call({shed_idle, N}, _From, M) ->
    Sorted = lists:sort([{Ts, Key} || {Key, {_Pid, Ts}} <- maps:to_list(M)]),
    Victims = lists:sublist(Sorted, N),
    [nestd_cell:shed(element(1, maps:get(Key, M))) || {_, Key} <- Victims],
    M2 = lists:foldl(fun({_, Key}, Acc) -> maps:remove(Key, Acc) end, M, Victims),
    {reply, {ok, length(Victims)}, M2}.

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
            {ok, Pid} = nestd_cell:start_link(App, C, I),
            %% Unlink: a cell crash must not take the router down;
            %% the monitor below cleans the registry entry.
            unlink(Pid),
            erlang:monitor(process, Pid),
            reg_table(), ets:insert(?REG, {Key, Pid}),
            {Pid, M#{Key => {Pid, now_mono()}}};
        {Pid, _} -> {Pid, M}
    end.

touch(Key, M) ->
    {Pid, _} = maps:get(Key, M),
    M#{Key := {Pid, now_mono()}}.

now_mono() -> erlang:monotonic_time(millisecond).
