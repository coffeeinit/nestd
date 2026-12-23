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
    Key = {App, Class, Id},
    case lookup(Key) of
        {ok, Pid} ->
            touch_fast(Key),
            try nestd_cell:message(Pid, Msg)
            catch exit:Reason ->
                    case non_delivery(Reason) of
                        true ->
                            %% Proven never processed (see
                            %% non_delivery/1): safe to go via
                            %% router, which re-activates the cell.
                            gen_server:call(
                              ?MODULE, {send, App, Class, Id, Msg},
                              ?CALL_TIMEOUT);
                        false ->
                            %% Timeout/crash: the cell may have
                            %% processed and persisted before
                            %% dying. Resending would duplicate
                            %% the message, so report the outcome
                            %% as unknown instead.
                            {error, {outcome_unknown, Reason}}
                    end
            end;
        none -> gen_server:call(?MODULE, {send, App, Class, Id, Msg}, ?CALL_TIMEOUT)
    end.
%% Exits that prove the message was never processed:
%% noproc (no such process), and normal/{shutdown,_} stops
%% (shed, idle timeout, self-fence). A cell is one gen_statem
%% handling events serially, and its message handler always
%% replies in the same event that persists -- so a planned
%% stop queued ahead of the call means the call sat unhandled
%% in the mailbox, and a stop queued behind it cannot lose
%% the reply. This is the ws park race: 30 connections to one
%% cell each queue a shed, an echo fast-path call lands behind
%% a shed call, exits {normal,{gen_statem,call,_}}, and must
%% be re-delivered via the router, not reported unknown.
%% Timeout and crash exits can happen after processing and
%% persisting, so they stay outcome_unknown, never resent.
non_delivery({noproc, {gen_statem, call, _}}) -> true;
non_delivery(noproc) -> true;
non_delivery({normal, {gen_statem, call, _}}) -> true;
non_delivery({{shutdown, _}, {gen_statem, call, _}}) -> true;
non_delivery(_) -> false.

get_state(Class, Id) -> get_state("default", Class, Id).
get_state(App, Class, Id) ->
    Key = {App, Class, Id},
    case lookup(Key) of
        {ok, Pid} ->
            touch_fast(Key),
            %% Read-only: retrying via the router after any
            %% exit cannot duplicate an effect.
            try nestd_cell:get_state(Pid)
            catch exit:_ -> gen_server:call(?MODULE, {get_state, App, Class, Id}, ?CALL_TIMEOUT) end;
        none -> gen_server:call(?MODULE, {get_state, App, Class, Id}, ?CALL_TIMEOUT)
    end.
lookup(Key) ->
    case ets:info(?REG) of
        undefined -> none;
        _ -> case ets:lookup(?REG, Key) of
                 [{Key, Pid, _Ts}] ->
                     case is_process_alive(Pid) of
                         true -> {ok, Pid}; false -> none end;
                 [{Key, Pid}] ->
                     case is_process_alive(Pid) of
                         true -> {ok, Pid}; false -> none end;
                 [] -> none
             end
    end.
%% Fast-path access still counts for LRU shed: stamp the ETS
%% entry so a busy resident cell never looks idle. No router
%% hop; a lost race with shed just updates nothing.
touch_fast(Key) ->
    case ets:info(?REG) of
        undefined -> ok;
        _ -> _ = (catch ets:update_element(?REG, Key,
                                           {3, now_mono()})), ok
    end.
fast_access(Key) ->
    case ets:info(?REG) of
        undefined -> none;
        _ -> case ets:lookup(?REG, Key) of
                 [{Key, _Pid, Ts}] -> Ts;
                 _ -> none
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
    send_attempt({App, C, I}, Msg, M, 3);

handle_call({get_state, App, C, I}, _From, M) ->
    Key = {App, C, I},
    case ensure(Key, M) of
        {ok, Pid, M2} ->
            try nestd_cell:get_state(Pid) of
                Reply -> {reply, Reply, touch(Key, M2)}
            catch exit:Reason ->
                    case non_delivery(Reason) of
                        true ->
                            M3 = drop(Key, M2),
                            case ensure(Key, M3) of
                                {ok, Pid2, M4} ->
                                    Reply =
                                        try nestd_cell:get_state(Pid2)
                                        catch exit:R3 ->
                                                {error,
                                                 {outcome_unknown, R3}}
                                        end,
                                    {reply, Reply, touch(Key, M4)};
                                {error, R2, M4} ->
                                    {reply, {error, R2}, M4}
                            end;
                        false ->
                            {reply,
                             {error, {outcome_unknown, Reason}}, M2}
                    end
            end;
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
    {Count, M2} = shed_lru(N, M, none),
    {reply, {ok, Count}, M2}.

%% Bounded re-delivery: each attempt that exits with a
%% non_delivery reason provably never processed the message
%% (stale entry, or a shed/idle stop queued ahead of the
%% call), so dropping the entry, re-activating and delivering
%% again is exactly-once. Attempts are bounded so a cell that
%% keeps stopping cannot spin the router; exhausting them is
%% a typed error, never a silent duplicate or drop.
send_attempt(Key, Msg, M, Attempts) ->
    case ensure(Key, M) of
        {ok, Pid, M2} ->
            try nestd_cell:message(Pid, Msg) of
                Reply -> {reply, Reply, touch(Key, M2)}
            catch exit:Reason ->
                    case non_delivery(Reason) andalso Attempts > 1 of
                        true ->
                            send_attempt(Key, Msg, drop(Key, M2),
                                         Attempts - 1);
                        false when Attempts =:= 1 ->
                            case non_delivery(Reason) of
                                true ->
                                    {reply,
                                     {error,
                                      {cell_unavailable, Reason}},
                                     drop(Key, M2)};
                                false ->
                                    {reply,
                                     {error,
                                      {outcome_unknown, Reason}},
                                     M2}
                            end;
                        false ->
                            {reply,
                             {error, {outcome_unknown, Reason}}, M2}
                    end
            end;
        {error, Reason, M2} -> {reply, {error, Reason}, M2}
    end.

%% Shed the N least-recently-used resident cells (freshest
%% known access wins: router touches and fast-path ETS stamps
%% both count), never ExcludeKey. Runs in the router process,
%% like shed_idle always has; shed_wait persists each victim.
shed_lru(N, M, ExcludeKey) when N > 0 ->
    Sorted = lists:sort(
               [{freshest(Key, Ts), Key}
                || {Key, {_Pid, Ts}} <- maps:to_list(M),
                   Key =/= ExcludeKey]),
    Victims = lists:sublist(Sorted, N),
    [shed_wait(element(1, maps:get(Key, M))) || {_, Key} <- Victims],
    [case ets:info(?REG) of
         undefined -> ok;
         _ -> ets:delete(?REG, Key)
     end || {_, Key} <- Victims],
    M2 = lists:foldl(fun({_, Key}, Acc) -> maps:remove(Key, Acc) end,
                     M, Victims),
    {length(Victims), M2};
shed_lru(_N, M, _ExcludeKey) -> {0, M}.

max_resident_cells() ->
    case application:get_env(nestd, max_resident_cells, 10000) of
        I when is_integer(I), I > 0 -> I;
        _ -> 10000
    end.

freshest(Key, RouterTs) ->
    case fast_access(Key) of
        none -> RouterTs;
        FastTs -> max(RouterTs, FastTs)
    end.

drop(Key, M) ->
    case ets:info(?REG) of
        undefined -> ok;
        _ -> ets:delete(?REG, Key)
    end,
    maps:remove(Key, M).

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
        _ -> ets:match_delete(?REG, {'_', Pid, '_'}),
         ets:match_delete(?REG, {'_', Pid})
    end,
    {noreply, maps:filter(fun(_, {P, _}) -> P =/= Pid end, M)};
handle_info(_, M) -> {noreply, M}.

ensure(Key = {App, C, I}, M) ->
    case maps:get(Key, M, none) of
        none ->
            %% Resident cap: shed LRU excess before activating
            %% a new cell, so resident count stays bounded.
            %% The cell being ensured is never a victim (it is
            %% not resident yet). A crashed cell reactivates
            %% on next message from persisted state; supervisor
            %% restart wiring is patch 2.
            Excess = nestd_pressure:cap_excess(maps:size(M),
                                               max_resident_cells()),
            {_Shed, M1} = shed_lru(Excess, M, Key),
            ensure_new(Key, App, C, I, M1);
        {Pid, _} -> {ok, Pid, M}
    end.

ensure_new(Key, App, C, I, M) ->
    case maps:get(Key, M, none) of
        none ->
            %% Cell init claims ownership; owned_by refuses here.
            case nestd_cell:start(App, C, I) of
                {ok, Pid} ->
                    erlang:monitor(process, Pid),
                    reg_table(),
                    ets:insert(?REG, {Key, Pid, now_mono()}),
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
