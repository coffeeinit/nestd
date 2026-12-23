%% Registry + on-demand activation + forwarding. Keys {App,Class,Id}
%% for multi-app isolation; send/3 uses default app. Tracks last
%% access for LRU shed under pressure.
%%
%% Activation is asynchronous (flaw 10): first-touch claim, load,
%% constructor and persist run in a per-key starter process, never
%% in this gen_server. Concurrent first-touch callers for the same
%% key coalesce onto one activation and queue as waiters; other
%% keys activate and send unblocked meanwhile. The router only
%% hands the caller a cell pid -- the caller talks to the cell
%% directly, so a slow cell message never blocks the router.
%%
%% Resident cells run under a per-cell nestd_cell_sup supervisor
%% (flaw 11, transient by default): an abnormal crash restarts the
%% cell from persisted state and the new pid is re-registered here
%% via {cell_up, Key, Pid}; planned stops (idle, shed, self-fence)
%% do not restart and leave no supervisor behind. With the
%% supervision feature off, cells start unsupervised as before.
%% Resident cap: resident + pending-activation + restarting cells
%% count toward max_resident_cells; activating beyond it sheds
%% LRU resident cells first (shedding victims leave the count at
%% once, so a victim finishing its persist can transiently exceed
%% the cap physically). If every counted cell is still pending
%% there is no resident victim and activation proceeds.
-module(nestd_router).
-behaviour(gen_server).
-export([start_link/0, send/3, send/4, get_state/2, get_state/3,
         peek_state/2, info/2, info/3,
         list_resident/0, set_alarm/3, shed/2, shed/3, shed_idle/1,
         delete_cell/2, delete_cell/3, gc_dry_run/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
%% Resident cells are published in a public ETS table; send and
%% get_state go straight to the cell process, skipping the router
%% hop. The router owns activation, supervision bookkeeping, shed
%% and the registry; a stale ETS entry falls back to the router.
-define(REG, nestd_router_reg).
%% First-touch persists (fsyncs) and a slow constructor can hold
%% queued callers; the 5s default call timeout is far too small.
-define(CALL_TIMEOUT, 180000).
-define(RESTART_TIMEOUT, 30000).
-define(SHED_TIMEOUT, 5000).

send(Class, Id, Msg) -> send("default", Class, Id, Msg).
send(App, Class, Id, Msg) ->
    Key = {App, Class, Id},
    case lookup(Key) of
        {ok, Pid} ->
            touch_fast(Key),
            deliver(Key, Pid, Msg, 3);
        none ->
            case ensure(Key, none) of
                {ok, Pid} -> deliver(Key, Pid, Msg, 3);
                {error, Reason} -> {error, Reason}
            end
    end.

%% Caller-side delivery with bounded re-delivery. Each attempt
%% that exits with a non_delivery reason provably never processed
%% the message, so asking the router for a (re-)activated pid and
%% delivering again is exactly-once. Timeout/crash exits can
%% happen after processing and persisting: outcome_unknown,
%% never resent (flaw 8).
deliver(Key, Pid, Msg, Attempts) ->
    try nestd_cell:message(Pid, Msg)
    catch exit:Reason ->
            case non_delivery(Reason) of
                true when Attempts > 1 ->
                    case ensure(Key, Pid) of
                        {ok, Pid2} ->
                            deliver(Key, Pid2, Msg, Attempts - 1);
                        {error, R2} -> {error, R2}
                    end;
                true ->
                    {error, {cell_unavailable, Reason}};
                false ->
                    {error, {outcome_unknown, Reason}}
            end
    end.

%% Exits that prove the message was never processed: noproc (no
%% such process), and normal/{shutdown,_} stops (shed, idle
%% timeout, self-fence). A cell is one gen_statem handling events
%% serially, and its message handler always replies in the same
%% event that persists -- so a planned stop queued ahead of the
%% call means the call sat unhandled in the mailbox, and a stop
%% queued behind it cannot lose the reply. This is the ws park
%% race: 30 connections to one cell each queue a shed, an echo
%% fast-path call lands behind a shed call, exits
%% {normal,{gen_statem,call,_}}, and must be re-delivered, not
%% reported unknown.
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
            read_state(Key, Pid, 3);
        none ->
            case ensure(Key, none) of
                {ok, Pid} -> read_state(Key, Pid, 3);
                {error, Reason} -> {error, Reason}
            end
    end.

read_state(Key, Pid, Attempts) ->
    try nestd_cell:get_state(Pid)
    catch exit:Reason ->
            case non_delivery(Reason) of
                true when Attempts > 1 ->
                    case ensure(Key, Pid) of
                        {ok, Pid2} ->
                            read_state(Key, Pid2, Attempts - 1);
                        {error, R2} -> {error, R2}
                    end;
                true ->
                    {error, {cell_unavailable, Reason}};
                false ->
                    {error, {outcome_unknown, Reason}}
            end
    end.

%% Ask the router for a resident pid, activating or waiting for
%% a restart/shed/delete already in flight if needed. StalePid is
%% the pid that just proved non-delivery (none for first touch):
%% the router must not hand that same dying pid back.
ensure(Key, StalePid) ->
    gen_server:call(?MODULE, {ensure, Key, StalePid},
                    ?CALL_TIMEOUT).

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

reg_insert(Key, Pid) ->
    reg_table(),
    ets:insert(?REG, {Key, Pid, now_mono()}),
    ok.

reg_delete(Key) ->
    case ets:info(?REG) of
        undefined -> ok;
        _ -> ets:delete(?REG, Key), ok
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
set_alarm(Class, Id, Ms) ->
    Key = {"default", Class, Id},
    case ensure(Key, none) of
        {ok, Pid} ->
            case is_process_alive(Pid) of
                true -> nestd_cell:set_alarm(Pid, Ms), ok;
                false ->
                    case ensure(Key, Pid) of
                        {ok, Pid2} ->
                            nestd_cell:set_alarm(Pid2, Ms), ok;
                        {error, Reason} -> {error, Reason}
                    end
            end;
        {error, Reason} -> {error, Reason}
    end.

list_resident() -> gen_server:call(?MODULE, list, ?CALL_TIMEOUT).

%% Resident/pending summary for one cell (ops + tests).
info(Class, Id) -> info("default", Class, Id).
info(App, Class, Id) ->
    gen_server:call(?MODULE, {info, {App, Class, Id}},
                    ?CALL_TIMEOUT).

shed(Class, Id) -> shed("default", Class, Id).
shed(App, Class, Id) ->
    gen_server:call(?MODULE, {shed, {App, Class, Id}},
                    ?CALL_TIMEOUT).

shed_idle(N) ->
    gen_server:call(?MODULE, {shed_idle, N}, ?CALL_TIMEOUT).

%% Permanent deletion: the router first makes the cell and its
%% supervisor go away (cancelling a pending activation, whose
%% queued callers get {error, {cell_deleted, _}}), then this
%% caller deletes state+ownership keys, then tells the router
%% the delete is done so queued senders activate a fresh cell
%% only after the keys are gone. Irreversible.
delete_cell(Class, Id) -> delete_cell("default", Class, Id).
delete_cell(App, Class, Id) ->
    Key = {App, Class, Id},
    {ok, go} = gen_server:call(?MODULE, {delete, Key},
                               ?CALL_TIMEOUT),
    Prefix = case App of "default" -> "cells/" ++ Class ++ "/" ++ Id;
                         _ -> "apps/" ++ App ++ "/cells/" ++ Class ++ "/" ++ Id end,
    Keys = nestd_store:list(Prefix),
    [nestd_store:delete(K) || K <- Keys],
    _ = (catch nestd_waker:delete_hint(Class, Id)),
    gen_server:cast(?MODULE, {delete_done, Key, self()}),
    {ok, length(Keys)}.

%% Superseded epoch state keys eligible for GC (dry-run, no delete).
gc_dry_run() ->
    {ok, [K || K <- nestd_store:list("cells"),
               string:find(K, "/epoch-") =/= nomatch]}.

%% ---- router state -------------------------------------------------
%% entries: Key => Entry; index: Pid => {Key, Role} for DOWN
%% dispatch; idle: Ref => {From, Remaining, Total} shed_idle
%% callers waiting for their victims.
%% Entry fields: state (pending|resident|restarting|shedding|
%% stopping|deleting), pid, sup, starter, restart, ts, waiters
%% (ensure Froms, FIFO), shed_waiters ({from,From}|{idle,Ref}),
%% delete_froms, delete_callers.

init([]) ->
    reg_table(),
    {ok, #{entries => #{}, index => #{}, idle => #{}}}.

new_entry(State) ->
    #{state => State, pid => none, sup => none, starter => none,
      restart => transient, ts => now_mono(), waiters => [],
      shed_waiters => [], delete_froms => [], delete_callers => []}.

get_entry(Key, S) -> maps:get(Key, maps:get(entries, S), none).

put_entry(Key, Entry, S) ->
    S#{entries := (maps:get(entries, S))#{Key => Entry}}.

drop_entry(Key, S) ->
    case get_entry(Key, S) of
        none -> S;
        Entry ->
            reg_delete(Key),
            Index = lists:foldl(
                      fun(P, Acc) when is_pid(P) -> maps:remove(P, Acc);
                         (_, Acc) -> Acc
                      end, maps:get(index, S),
                      [maps:get(pid, Entry), maps:get(sup, Entry),
                       maps:get(starter, Entry)] ++
                      maps:get(delete_callers, Entry)),
            S#{entries := maps:remove(Key, maps:get(entries, S)),
               index := Index}
    end.

index_pid(Pid, Key, Role, S) when is_pid(Pid) ->
    erlang:monitor(process, Pid),
    S#{index := (maps:get(index, S))#{Pid => {Key, Role}}};
index_pid(_Pid, _Key, _Role, S) -> S.

reply_waiters(Entry, Reply) ->
    [gen_server:reply(From, Reply)
     || From <- maps:get(waiters, Entry)],
    ok.

%% ---- ensure --------------------------------------------------------

handle_call({ensure, Key, StalePid}, From, S) ->
    case get_entry(Key, S) of
        none ->
            Entry = (new_entry(pending))#{waiters => [From]},
            {noreply, start_activation(Key, Entry, S)};
        Entry = #{state := resident, pid := Pid} ->
            cond_ensure_resident(Key, Entry, Pid, StalePid, From, S);
        Entry ->
            %% pending / restarting / shedding / stopping /
            %% deleting: queue behind whatever is in flight.
            Entry2 = Entry#{waiters := maps:get(waiters, Entry) ++ [From],
                            ts := now_mono()},
            {noreply, put_entry(Key, Entry2, S)}
    end;
handle_call(list, _From, S) ->
    Resident = [{C, I}
                || {{"default", C, I}, #{state := resident}} <-
                       maps:to_list(maps:get(entries, S))],
    {reply, Resident, S};
handle_call({info, Key}, _From, S) ->
    Reply = case get_entry(Key, S) of
                none -> not_found;
                Entry -> {ok, maps:with([state, pid, sup, restart],
                                        Entry)}
            end,
    {reply, Reply, S};
handle_call({shed, Key}, From, S) ->
    case get_entry(Key, S) of
        none -> {reply, {ok, 0}, S};
        #{state := deleting} ->
            {reply, {ok, 0}, S};
        Entry = #{state := pending} ->
            %% Shed after activation completes (ensure waiters
            %% are replied first; their delivery then races the
            %% shed exactly like a resident shed, non-delivery
            %% re-activates exactly once).
            Entry2 = Entry#{shed_waiters :=
                                maps:get(shed_waiters, Entry) ++
                                [{from, From}]},
            {noreply, put_entry(Key, Entry2, S)};
        Entry = #{state := shedding} ->
            Entry2 = Entry#{shed_waiters :=
                                maps:get(shed_waiters, Entry) ++
                                [{from, From}]},
            {noreply, put_entry(Key, Entry2, S)};
        Entry ->
            Entry2 = Entry#{shed_waiters :=
                                maps:get(shed_waiters, Entry) ++
                                [{from, From}]},
            {noreply, initiate_shed(Key, Entry2, S)}
    end;
handle_call({shed_idle, N}, From, S) ->
    Victims = lru_victims(N, S, none),
    case Victims of
        [] -> {reply, {ok, 0}, S};
        _ ->
            Ref = make_ref(),
            S1 = S#{idle := (maps:get(idle, S))#{Ref =>
                        {From, length(Victims), length(Victims)}}},
            S2 = lists:foldl(
                   fun(Key, Acc) ->
                           Entry = get_entry(Key, Acc),
                           Entry2 = Entry#{shed_waiters :=
                                               maps:get(shed_waiters, Entry) ++
                                               [{idle, Ref}]},
                           initiate_shed(Key, Entry2, Acc)
                   end, S1, Victims),
            {noreply, S2}
    end;
handle_call({delete, Key}, From, S) ->
    {CallerPid, _Tag} = From,
    case get_entry(Key, S) of
        none ->
            Entry = (new_entry(deleting))#{delete_callers => [CallerPid]},
            gen_server:reply(From, {ok, go}),
            S1 = index_pid(CallerPid, Key, delete_caller, S),
            {noreply, put_entry(Key, Entry, S1)};
        Entry = #{state := deleting} ->
            Entry2 = Entry#{delete_froms :=
                                maps:get(delete_froms, Entry) ++ [From],
                            delete_callers :=
                                maps:get(delete_callers, Entry) ++
                                [CallerPid]},
            S1 = index_pid(CallerPid, Key, delete_caller, S),
            {noreply, put_entry(Key, Entry2, S1)};
        Entry = #{state := pending} ->
            %% Cancel queued callers; the starter result is shed
            %% on arrival, never routed.
            reply_waiters(Entry, {error, {cell_deleted, Key}}),
            Entry2 = Entry#{waiters := [],
                            delete_froms :=
                                maps:get(delete_froms, Entry) ++ [From],
                            delete_callers :=
                                maps:get(delete_callers, Entry) ++
                                [CallerPid]},
            S1 = index_pid(CallerPid, Key, delete_caller, S),
            {noreply, put_entry(Key, Entry2, S1)};
        Entry ->
            Entry2 = Entry#{delete_froms :=
                                maps:get(delete_froms, Entry) ++ [From],
                            delete_callers :=
                                maps:get(delete_callers, Entry) ++
                                [CallerPid]},
            S1 = index_pid(CallerPid, Key, delete_caller, S),
            S2 = put_entry(Key, Entry2, S1),
            case maps:get(state, Entry2) of
                shedding -> {noreply, S2};
                _ -> {noreply, initiate_shed(Key, Entry2, S2)}
            end
    end;
handle_call(_Other, _From, S) ->
    {reply, {error, unknown_request}, S}.

cond_ensure_resident(Key, Entry, Pid, StalePid, From, S) ->
    Alive = is_pid(Pid) andalso is_process_alive(Pid),
    if Pid =/= StalePid andalso Alive ->
            {reply, {ok, Pid},
             put_entry(Key, Entry#{ts := now_mono()}, S)};
       Pid =:= StalePid andalso Alive ->
            %% Proven non-delivery from a planned stop: the cell
            %% is terminating. Queue behind its DOWN, then
            %% re-activate; never hand the dying pid back.
            Entry2 = Entry#{state := stopping,
                            waiters := maps:get(waiters, Entry) ++ [From],
                            ts := now_mono()},
            erlang:send_after(?SHED_TIMEOUT, self(),
                              {shed_timeout, Key, Pid}),
            reg_delete(Key),
            {noreply, put_entry(Key, Entry2, S)};
       true ->
            %% Dead pid, DOWN not yet processed: restart in
            %% flight if a supervisor will bring it back, else
            %% fresh activation. The stale DOWN is ignored by
            %% pid mismatch when it arrives.
            Sup = maps:get(sup, Entry),
            Restart = maps:get(restart, Entry),
            reg_delete(Key),
            case is_pid(Sup) andalso is_process_alive(Sup)
                 andalso Restart =/= temporary of
                true ->
                    Entry2 = Entry#{state := restarting, pid := none,
                                    waiters := maps:get(waiters, Entry) ++ [From],
                                    ts := now_mono()},
                    erlang:send_after(?RESTART_TIMEOUT, self(),
                                      {restart_timeout, Key, Sup}),
                    {noreply, put_entry(Key, Entry2, S)};
                false ->
                    terminate_sup(Sup),
                    S1 = drop_entry(Key, S),
                    Entry2 = (new_entry(pending))#{waiters => [From]},
                    {noreply, start_activation(Key, Entry2, S1)}
            end
    end.

handle_cast({delete_done, Key, CallerPid}, S) ->
    {noreply, delete_done(Key, CallerPid, S)};
handle_cast(_Other, S) -> {noreply, S}.

delete_done(Key, CallerPid, S) ->
    case get_entry(Key, S) of
        Entry = #{state := deleting} ->
            Callers = lists:delete(CallerPid,
                                   maps:get(delete_callers, Entry)),
            Entry2 = Entry#{delete_callers := Callers},
            S1 = put_entry(Key, Entry2, S),
            case Callers of
                [] ->
                    case maps:get(waiters, Entry2) of
                        [] -> drop_entry(Key, S1);
                        Waiters ->
                            Entry3 = (new_entry(pending))#{waiters => Waiters},
                            S2 = drop_entry(Key, S1),
                            start_activation(Key, Entry3, S2)
                    end;
                _ -> S1
            end;
        _ -> S
    end.

%% ---- activation ----------------------------------------------------

%% Cap first (shed LRU resident victims), then spawn the starter.
%% Entry is pending with its waiters already queued.
start_activation(Key, Entry, S) ->
    S1 = enforce_cap_for_new(Key, S),
    Router = self(),
    {Starter, _Ref} =
        spawn_monitor(fun() ->
                              %% Supervisor start_link links us; a
                              %% child init failure must return as a
                              %% typed error, not kill the starter.
                              process_flag(trap_exit, true),
                              Result = (catch activate(Key)),
                              Router ! {activation_done, Key,
                                        self(), Result}
                      end),
    Entry2 = Entry#{state := pending, starter := Starter,
                    pid := none, sup := none},
    S2 = index_pid(Starter, Key, starter, S1),
    put_entry(Key, Entry2, S2).

activate({App, Class, Id}) ->
    case nestd_features:check(supervision) of
        ok ->
            Config = (nestd_cell_sup:config_for(Class))#{router_register => true},
            case nestd_cell_sup:start_link(App, Class, Id, Config) of
                {ok, Sup} ->
                    %% Starter is short-lived; a supervisor whose
                    %% parent exits terminates, so unlink -- the
                    %% router monitors the supervisor instead.
                    unlink(Sup),
                    case supervisor:which_children(Sup) of
                        [{_Id, Pid, worker, _}] when is_pid(Pid) ->
                            {ok, Sup, Pid};
                        [{_Id, restarting, worker, _}] ->
                            {ok, Sup, restarting};
                        [] -> {ok, Sup, none};
                        Other -> {ok, Sup, {unexpected_children, Other}}
                    end;
                {error, Reason} -> {error, normalize_error(Reason)}
            end;
        {error, _} ->
            %% Supervision feature off: unsupervised start, the
            %% router monitor is the only bookkeeping.
            case nestd_cell:start(App, Class, Id) of
                {ok, Pid} -> {ok, none, Pid};
                {error, Reason} -> {error, normalize_error(Reason)}
            end
    end.

%% Activation refusals keep their typed reason however the
%% supervisor wrapped them.
normalize_error({shutdown, {failed_to_start_child, _Id, Reason}}) ->
    normalize_error(Reason);
normalize_error({shutdown, Reason}) -> normalize_error(Reason);
normalize_error({ownership_refused, Reason}) -> Reason;
normalize_error(Reason) -> Reason.

handle_info({activation_done, Key, Starter, Result}, S) ->
    case get_entry(Key, S) of
        Entry = #{state := pending, starter := Starter} ->
            {noreply, activation_done(Key, Entry, Result, S)};
        _ -> {noreply, S}
    end;
handle_info({cell_up, Key, Pid}, S) ->
    {noreply, cell_up(Key, Pid, S)};
handle_info({restart_timeout, Key, Sup}, S) ->
    case get_entry(Key, S) of
        Entry = #{state := restarting, sup := Sup} ->
            terminate_sup(Sup),
            reply_waiters(Entry,
                          {error, {cell_unavailable, restart_timeout}}),
            {noreply, finish_gone(Key, Entry, S)};
        _ -> {noreply, S}
    end;
handle_info({shed_timeout, Key, Pid}, S) ->
    case get_entry(Key, S) of
        Entry = #{state := State, pid := Pid}
          when State =:= shedding; State =:= stopping ->
            %% Cell did not stop in time: force it. Terminate
            %% persist is lost, but a hung cell must not block
            %% shed/delete forever (previous shed_wait returned
            %% after 5s too).
            terminate_sup(maps:get(sup, Entry)),
            case is_pid(Pid) andalso is_process_alive(Pid) of
                true -> exit(Pid, kill);
                false -> ok
            end,
            {noreply, complete_shed(Key, Entry, S)};
        _ -> {noreply, S}
    end;
handle_info({'DOWN', _Ref, process, Pid, Reason}, S) ->
    {noreply, down(Pid, Reason, S)};
handle_info(_Other, S) -> {noreply, S}.

activation_done(Key, Entry, Result, S) ->
    {_App, Class, _Id} = Key,
    Restart = maps:get(restart, nestd_cell_sup:config_for(Class),
                       transient),
    Entry1 = Entry#{starter := none, restart := Restart},
    case {maps:get(delete_froms, Entry1), Result} of
        {[_ | _], {ok, Sup, Pid}} when is_pid(Pid) ->
            Entry2 = Entry1#{pid := Pid, sup := Sup},
            S1 = index_pid(Pid, Key, cell, S),
            S2 = index_pid(Sup, Key, sup, S1),
            initiate_shed(Key, Entry2, put_entry(Key, Entry2, S2));
        {[_ | _], {ok, Sup, _Other}} ->
            terminate_sup(Sup),
            to_deleting(Key, Entry1, S);
        {[_ | _], _Error} ->
            to_deleting(Key, Entry1, S);
        {[], {ok, Sup, Pid}} when is_pid(Pid) ->
            case is_process_alive(Pid) of
                true ->
                    Entry2 = Entry1#{state := resident, pid := Pid,
                                     sup := Sup, ts := now_mono()},
                    S1 = index_pid(Pid, Key, cell, S),
                    S2 = index_pid(Sup, Key, sup, S1),
                    reg_insert(Key, Pid),
                    reply_waiters(Entry2, {ok, Pid}),
                    Entry3 = Entry2#{waiters := []},
                    S3 = put_entry(Key, Entry3, S2),
                    case maps:get(shed_waiters, Entry3) of
                        [] -> S3;
                        _ -> initiate_shed(Key, Entry3, S3)
                    end;
                false ->
                    %% Died between start and report: supervisor
                    %% restart (or not) decides, via DOWN/cell_up.
                    Entry2 = Entry1#{state := restarting, pid := none,
                                     sup := Sup},
                    S1 = index_pid(Sup, Key, sup, S),
                    erlang:send_after(?RESTART_TIMEOUT, self(),
                                      {restart_timeout, Key, Sup}),
                    put_entry(Key, Entry2, S1)
            end;
        {[], {ok, Sup, restarting}} ->
            Entry2 = Entry1#{state := restarting, pid := none,
                             sup := Sup},
            S1 = index_pid(Sup, Key, sup, S),
            erlang:send_after(?RESTART_TIMEOUT, self(),
                              {restart_timeout, Key, Sup}),
            put_entry(Key, Entry2, S1);
        {[], {ok, Sup, _None}} ->
            %% Came up and planned-stopped immediately (tiny
            %% idle): no supervisor may linger.
            terminate_sup(Sup),
            reply_waiters(Entry1,
                          {error, {cell_unavailable, stopped}}),
            S1 = reply_shed_waiters(Entry1, {ok, 0}, S),
            drop_entry(Key, put_entry(Key, Entry1, S1));
        {[], {error, Reason}} ->
            reply_waiters(Entry1, {error, Reason}),
            S1 = reply_shed_waiters(Entry1, {ok, 0}, S),
            drop_entry(Key, put_entry(Key, Entry1, S1));
        {[], Other} ->
            reply_waiters(Entry1,
                          {error, {activation_failed, Other}}),
            S1 = reply_shed_waiters(Entry1, {ok, 0}, S),
            drop_entry(Key, put_entry(Key, Entry1, S1))
    end.

%% Delete caller(s) may now delete store keys; queued ensure
%% waiters stay queued until delete_done.
to_deleting(Key, Entry, S) ->
    [gen_server:reply(From, {ok, go})
     || From <- maps:get(delete_froms, Entry)],
    Entry2 = Entry#{state := deleting, pid := none, sup := none,
                    starter := none, delete_froms := []},
    reg_delete(Key),
    put_entry(Key, Entry2, S).

cell_up(Key, Pid, S) ->
    case get_entry(Key, S) of
        Entry = #{state := pending} ->
            %% Activation race: remember the pid; the starter
            %% report completes the waiters.
            S1 = index_pid(Pid, Key, cell, S),
            put_entry(Key, Entry#{pid := Pid}, S1);
        Entry = #{state := restarting} ->
            Entry2 = Entry#{state := resident, pid := Pid,
                            ts := now_mono()},
            S1 = index_pid(Pid, Key, cell, S),
            reg_insert(Key, Pid),
            reply_waiters(Entry2, {ok, Pid}),
            Entry3 = Entry2#{waiters := []},
            S2 = put_entry(Key, Entry3, S1),
            case maps:get(shed_waiters, Entry3) of
                [] -> S2;
                _ -> initiate_shed(Key, Entry3, S2)
            end;
        Entry = #{state := resident, pid := OldPid}
          when OldPid =/= Pid ->
            %% Supervisor restarted before we processed the old
            %% DOWN: adopt the new pid, stale DOWN is ignored.
            Entry2 = Entry#{pid := Pid, ts := now_mono()},
            S1 = index_pid(Pid, Key, cell, S),
            reg_insert(Key, Pid),
            put_entry(Key, Entry2, S1);
        _ ->
            %% Shedding/deleting/unknown: never resurrect routing.
            case ets:info(?REG) of
                undefined -> S;
                _ ->
                    case ets:lookup(?REG, Key) of
                        [{Key, Pid, _}] -> ets:delete(?REG, Key);
                        [{Key, Pid}] -> ets:delete(?REG, Key);
                        _ -> ok
                    end,
                    S
            end
    end.

%% ---- DOWN dispatch ---------------------------------------------------

down(Pid, Reason, S) ->
    case maps:get(Pid, maps:get(index, S), none) of
        none -> S;
        {Key, Role} ->
            S1 = S#{index := maps:remove(Pid, maps:get(index, S))},
            case get_entry(Key, S1) of
                none -> S1;
                Entry -> down_role(Role, Key, Entry, Pid, Reason, S1)
            end
    end.

down_role(cell, Key, Entry, Pid, Reason, S) ->
    case maps:get(pid, Entry) of
        Pid -> cell_down(Key, Entry, Reason, S);
        _ -> S
    end;
down_role(sup, Key, Entry, Pid, _Reason, S) ->
    case maps:get(sup, Entry) of
        Pid -> sup_down(Key, Entry, S);
        _ -> S
    end;
down_role(starter, Key, Entry, Pid, Reason, S) ->
    case {maps:get(state, Entry), maps:get(starter, Entry)} of
        {pending, Pid} when Reason =/= normal ->
            reply_waiters(Entry,
                          {error, {activation_failed, Reason}}),
            S1 = reply_shed_waiters(Entry, {ok, 0}, S),
            finish_gone(Key, Entry#{starter := none}, S1);
        _ -> S
    end;
down_role(delete_caller, Key, Entry, Pid, _Reason, S) ->
    _ = Entry,
    delete_done(Key, Pid, S).

cell_down(Key, Entry, Reason, S) ->
    reg_delete(Key),
    State = maps:get(state, Entry),
    Sup = maps:get(sup, Entry),
    Restart = maps:get(restart, Entry),
    Planned = Reason =:= normal orelse
              (is_tuple(Reason) andalso element(1, Reason) =:= shutdown),
    SupAlive = is_pid(Sup) andalso is_process_alive(Sup),
    WillRestart = SupAlive andalso Restart =/= temporary andalso
                  (not Planned orelse Restart =:= permanent),
    case State of
        pending ->
            put_entry(Key, Entry#{pid := none}, S);
        resident when WillRestart ->
            Entry2 = Entry#{state := restarting, pid := none},
            erlang:send_after(?RESTART_TIMEOUT, self(),
                              {restart_timeout, Key, Sup}),
            put_entry(Key, Entry2, S);
        resident ->
            %% Planned stop (idle/shed/self-fence) or temporary
            %% crash: no restart, no lingering supervisor.
            terminate_sup(Sup),
            finish_gone(Key, Entry#{pid := none, sup := none}, S);
        restarting when Planned andalso Restart =/= permanent ->
            %% Ensure raced a planned stop and queued as
            %% restarting, but transient/temporary planned stops
            %% never restart: activate fresh for the waiters.
            terminate_sup(Sup),
            finish_gone(Key, Entry#{pid := none, sup := none}, S);
        restarting ->
            put_entry(Key, Entry#{pid := none}, S);
        shedding -> complete_shed(Key, Entry, S);
        stopping -> complete_shed(Key, Entry, S);
        deleting -> S
    end.

sup_down(Key, Entry, S) ->
    State = maps:get(state, Entry),
    Entry1 = Entry#{sup := none},
    case State of
        restarting ->
            %% Restart intensity exhausted or supervisor killed:
            %% queued callers get a typed error; the next ensure
            %% activates fresh.
            reg_delete(Key),
            reply_waiters(Entry1,
                          {error, {cell_unavailable, supervisor_down}}),
            S1 = reply_shed_waiters(Entry1, {ok, 1}, S),
            finish_gone(Key, Entry1#{waiters := [],
                                     shed_waiters := []}, S1);
        shedding -> complete_shed(Key, Entry1, S);
        stopping -> complete_shed(Key, Entry1, S);
        resident ->
            %% Supervisor died but cell may still be alive as an
            %% orphan; its own DOWN will clean up. Keep routing
            %% to the live cell meanwhile.
            put_entry(Key, Entry1, S);
        _ -> put_entry(Key, Entry1, S)
    end.

%% Entry is gone for routing purposes: delete callers proceed,
%% queued ensure waiters re-activate, otherwise drop.
finish_gone(Key, Entry, S) ->
    case maps:get(delete_froms, Entry) of
        [_ | _] -> to_deleting(Key, Entry, S);
        [] ->
            case maps:get(waiters, Entry) of
                [] -> drop_entry(Key, put_entry(Key, Entry, S));
                Waiters ->
                    Entry2 = (new_entry(pending))#{waiters => Waiters},
                    S1 = drop_entry(Key, put_entry(Key, Entry, S)),
                    start_activation(Key, Entry2, S1)
            end
    end.

%% ---- shed --------------------------------------------------------------

initiate_shed(Key, Entry, S) ->
    Pid = maps:get(pid, Entry),
    Sup = maps:get(sup, Entry),
    Entry2 = Entry#{state := shedding},
    reg_delete(Key),
    case is_pid(Pid) andalso is_process_alive(Pid) of
        true ->
            case maps:get(restart, Entry2) =:= permanent
                 andalso is_pid(Sup) of
                true ->
                    %% Permanent cells restart on planned stop, so
                    %% explicit shed stops the supervisor (which
                    %% terminates the cell, persist included).
                    terminate_sup(Sup);
                false ->
                    nestd_cell:shed_async(Pid)
            end,
            erlang:send_after(?SHED_TIMEOUT, self(),
                              {shed_timeout, Key, Pid});
        false ->
            terminate_sup(Sup),
            erlang:send_after(0, self(), {shed_timeout, Key, Pid})
    end,
    put_entry(Key, Entry2, S).

complete_shed(Key, Entry, S) ->
    terminate_sup(maps:get(sup, Entry)),
    reg_delete(Key),
    S1 = reply_shed_waiters(Entry, {ok, 1}, S),
    Entry1 = Entry#{pid := none, sup := none, shed_waiters := []},
    finish_gone(Key, Entry1, S1).

reply_shed_waiters(Entry, Reply, S) ->
    lists:foldl(
      fun({from, From}, Acc) ->
              gen_server:reply(From, Reply), Acc;
         ({idle, Ref}, Acc) ->
              case maps:get(Ref, maps:get(idle, Acc), none) of
                  none -> Acc;
                  {From, 1, Total} ->
                      gen_server:reply(From, {ok, Total}),
                      Acc#{idle := maps:remove(Ref,
                                                maps:get(idle, Acc))};
                  {From, Remaining, Total} ->
                      Acc#{idle := (maps:get(idle, Acc))#{Ref =>
                              {From, Remaining - 1, Total}}}
              end
      end, S, maps:get(shed_waiters, Entry)).

terminate_sup(Sup) when is_pid(Sup) ->
    case is_process_alive(Sup) of
        true ->
            spawn(fun() -> catch gen_server:stop(Sup, shutdown, 5000) end),
            ok;
        false -> ok
    end;
terminate_sup(_Sup) -> ok.

%% ---- resident cap / LRU ------------------------------------------------
%% Local enforcement is cap-at-activation (nestd_pressure:
%% cap_excess/2) plus nestd_pressure:enforce_cap/1 on demand via
%% shed_idle. The pressure latch/rebalance helpers are fleet-level
%% pure decisions for multi-node sampling, not a local timer.

max_resident_cells() ->
    case application:get_env(nestd, max_resident_cells, 10000) of
        I when is_integer(I), I > 0 -> I;
        _ -> 10000
    end.

counted_cells(S) ->
    length([1 || {_Key, #{state := State}} <-
                     maps:to_list(maps:get(entries, S)),
                 State =:= resident orelse State =:= pending orelse
                 State =:= restarting]).

enforce_cap_for_new(Key, S) ->
    Excess = nestd_pressure:cap_excess(counted_cells(S),
                                       max_resident_cells()),
    Victims = lru_victims(Excess, S, Key),
    lists:foldl(fun(Victim, Acc) ->
                        initiate_shed(Victim,
                                      get_entry(Victim, Acc), Acc)
                end, S, Victims).

%% LRU resident victims (freshest known access wins: router
%% touches and fast-path ETS stamps both count), never ExcludeKey.
lru_victims(N, _S, _ExcludeKey) when N =< 0 -> [];
lru_victims(N, S, ExcludeKey) ->
    Sorted = lists:sort(
               [{freshest(Key, maps:get(ts, Entry)), Key}
                || {Key, Entry = #{state := resident}} <-
                       maps:to_list(maps:get(entries, S)),
                   Key =/= ExcludeKey]),
    [Key || {_Ts, Key} <- lists:sublist(Sorted, N)].

freshest(Key, RouterTs) ->
    case fast_access(Key) of
        none -> RouterTs;
        FastTs -> max(RouterTs, FastTs)
    end.

now_mono() -> erlang:monotonic_time(millisecond).
