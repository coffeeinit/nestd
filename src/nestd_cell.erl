%% One gen_statem per resident cell. Dormant/inactive = no process;
%% state persisted in store. Default app: cells/<class>/<id>/state;
%% other apps: apps/<app>/cells/<class>/<id>/state.
%%
%% Constructor rerun: a per-class activation callback registered with
%% register_constructor/2,3 (or app env `cell_constructors` =
%% #{Class => Spec} / #{{App, Class} => Spec}) runs on EVERY
%% activation, including re-activation after shed/idle. Persisted
%% state is loaded first and preserved; the constructor sees it and
%% may return a replacement state. The activation count is kept in
%% the persisted state (`activations`) and observable via get_state
%% and activation_count/1,3; the constructor cannot reset it.
%%
%% Constructor spec:
%%   fun(Context) -> ok | {ok, NewState} | {error, Reason}
%%   fun(() -> ok | {ok, NewState} | {error, Reason})
%%   Module (atom) exporting init_cell/1 (or constructor/1) with the
%%     fun/1 contract above.
%% Context: #{app, class, id, state, activation} where state is the
%% preserved state (activations already incremented) and activation
%% is the new activation number. A constructor error/crash fails the
%% activation ({error, {constructor_failed, _}} from start_link);
%% the cell never comes up half-initialised.
-module(nestd_cell).
-behaviour(gen_statem).
-export([start_link/2, start_link/3, start_link/4, start/3,
         message/2, get_state/1, set_alarm/2,
         shed/1, shed_async/1, register_constructor/2, register_constructor/3,
         unregister_constructor/1, unregister_constructor/2,
         constructor/1, constructor/2,
         activation_count/1, activation_count/3]).
-export([callback_mode/0, init/1, handle_event/4, terminate/3,
         code_change/4]).

start_link(Class, Id) -> start_link("default", Class, Id).
%% Unlinked start for router: activation refusal must not kill
%% the router via link exit signal.
start(App, Class, Id) ->
    case gen_statem:start(?MODULE,
                          {norm(App), norm(Class), norm(Id), #{}}, []) of
        {error, {shutdown, Reason}} -> {error, Reason};
        Other -> Other
    end.
start_link(App, Class, Id) -> start_link(App, Class, Id, #{}).
%% Opts: #{router_register => boolean()} -- when true, notify
%% nestd_router {cell_up, Key, Pid} after each successful
%% (re)activation, so a supervisor-restarted pid becomes the
%% routed pid. Standalone cells do not register.
start_link(App, Class, Id, Opts) ->
    case gen_statem:start_link(?MODULE,
                               {norm(App), norm(Class), norm(Id),
                                Opts}, []) of
        {error, {shutdown, Reason}} -> {error, Reason};
        Other -> Other
    end.
%% Every message persists (fsyncs) before replying and a hot
%% cell serialises its queue, so the 5s default call timeout
%% is too small under concurrent load (SEP-A run_cell).
-define(CALL_TIMEOUT, 180000).
message(Pid, Msg) -> gen_statem:call(Pid, {message, Msg}, ?CALL_TIMEOUT).
get_state(Pid) -> gen_statem:call(Pid, get_state, ?CALL_TIMEOUT).
set_alarm(Pid, Ms) -> gen_statem:cast(Pid, {set_alarm, Ms}).
%% Synchronous shed: caller (delete/GC) must know terminate-time
%% persist finished before it deletes keys.
shed(Pid) ->
    case catch gen_statem:call(Pid, shed, 5000) of
        ok -> ok;
        _ -> gen_statem:cast(Pid, shed)
    end.
%% Router shed: cast only, the router waits for the cell DOWN
%% (terminate-time persist finished) without blocking.
shed_async(Pid) -> gen_statem:cast(Pid, shed).

%% ---- constructor registry (persistent_term: survives shed, no
%% extra supervised process needed) ------------------------------------

register_constructor(Class, Spec) ->
    register_constructor("default", Class, Spec).
register_constructor(App, Class, Spec) ->
    case validate_constructor(Spec) of
        ok ->
            persistent_term:put(ctor_key(norm(App), norm(Class)), Spec),
            ok;
        {error, _} = E -> E
    end.

unregister_constructor(Class) -> unregister_constructor("default", Class).
unregister_constructor(App, Class) ->
    persistent_term:erase(ctor_key(norm(App), norm(Class))),
    ok.

constructor(Class) -> constructor("default", Class).
constructor(App, Class) ->
    case lookup_constructor(norm(App), norm(Class)) of
        none -> {error, {constructor_not_found, norm(Class)}};
        Spec -> {ok, Spec}
    end.

ctor_key(App, Class) -> {?MODULE, constructor, App, Class}.

lookup_constructor(App, Class) ->
    case persistent_term:get(ctor_key(App, Class), none) of
        none ->
            Env = application:get_env(nestd, cell_constructors, #{}),
            case Env of
                M when is_map(M) ->
                    case maps:get({App, Class}, M, none) of
                        none -> maps:get(Class, M, none);
                        Spec -> Spec
                    end;
                _ -> none
            end;
        Spec -> Spec
    end.

validate_constructor(F) when is_function(F, 0); is_function(F, 1) -> ok;
validate_constructor(M) when is_atom(M) ->
    case code:ensure_loaded(M) of
        {module, M} ->
            case erlang:function_exported(M, init_cell, 1) orelse
                 erlang:function_exported(M, constructor, 1) of
                true -> ok;
                false -> {error, {invalid_constructor,
                                  {module_missing_init_cell, M}}}
            end;
        {error, R} -> {error, {invalid_constructor, {module_not_loaded, M, R}}}
    end;
validate_constructor(Other) -> {error, {invalid_constructor, Other}}.

run_constructor(none, Context) -> {ok, maps:get(state, Context)};
run_constructor(Spec, Context) ->
    Result = try
                 case Spec of
                     F when is_function(F, 1) -> F(Context);
                     F when is_function(F, 0) -> F();
                     M when is_atom(M) ->
                         case erlang:function_exported(M, init_cell, 1) of
                             true -> M:init_cell(Context);
                             false -> M:constructor(Context)
                         end
                 end
             catch C:R -> {error, {crashed, C, R}}
             end,
    State = maps:get(state, Context),
    case Result of
        ok -> {ok, State};
        {ok, NewState} when is_map(NewState) ->
            case valid_state(NewState) of
                true ->
                    %% Constructor may reshape state but not
                    %% reset the activation count or drop the
                    %% core keys.
                    {ok, normalize(NewState#{activations :=
                                             maps:get(activations, State)})};
                false -> {error, invalid_constructor_state}
            end;
        {error, Reason} -> {error, Reason};
        Other -> {error, {bad_constructor_result, Other}}
    end.

%% Activation count of a resident cell (pid), or of the persisted
%% state for App/Class/Id without activating it (0 if never run).
activation_count(Pid) when is_pid(Pid) ->
    gen_statem:call(Pid, activation_count, ?CALL_TIMEOUT).
activation_count(App, Class, Id) ->
    S = load_state(norm(App), norm(Class), norm(Id)),
    {ok, maps:get(activations, S, 0)}.

callback_mode() -> handle_event_function.

key("default", C, I) -> "cells/" ++ C ++ "/" ++ I ++ "/state";
key(App, C, I) -> "apps/" ++ App ++ "/cells/" ++ C ++ "/" ++ I ++ "/state".

init({App, Class, Id}) -> init({App, Class, Id, #{}});
init({App, Class, Id, Opts}) ->
    %% Ownership wired into activation: claim (epoch) before the
    %% cell exists; owned elsewhere = activation refused typed.
    Claim = case App of
                "default" -> nestd_fleet:claim_cell(
                               Class, Id, nestd_fleet:node_id());
                _ -> nestd_fleet:claim_cell(
                       App, Class, Id, nestd_fleet:node_id())
            end,
    case Claim of
        {ok, Epoch} ->
            try init_claimed(App, Class, Id, Epoch, Opts)
            catch throw:{corrupt_state, Reason} ->
                      {stop, {shutdown, {corrupt_state, Reason}}}
            end;
        {error, Reason} -> {stop, {shutdown, {ownership_refused, Reason}}}
    end.
init_claimed(App, Class, Id, Epoch, Opts) ->
    Loaded = case (catch load_state(App, Class, Id)) of
                 {'EXIT', LoadReason} ->
                     %% Corrupt persisted state is a typed
                     %% activation refusal, never a crash and
                     %% never a silently fresh cell.
                     throw({corrupt_state, LoadReason});
                 S -> normalize(S)
             end,
    Activation = maps:get(activations, Loaded, 0) + 1,
    State0 = Loaded#{activations := Activation},
    Context = #{app => App, class => Class, id => Id,
                state => State0, activation => Activation},
    Spec = lookup_constructor(App, Class),
    case run_constructor(Spec, Context) of
        {ok, CtorState} ->
            {HistMessages, HistInbox} =
                trim_history(maps:get(messages, CtorState, []),
                             maps:get(inbox, CtorState, [])),
            State = CtorState#{messages => HistMessages,
                            inbox => HistInbox},
            Idle = application:get_env(nestd, idle_ms, 60000),
            D = #{app => App, class => Class, id => Id,
                  state => State, idle => Idle, epoch => Epoch},
            schedule_renew(),
            %% Persist immediately so the activation (and any
            %% constructor state change) is durable even if the
            %% cell is shed before its first message.
            case persist(D) of
                ok ->
                    case maps:get(router_register, Opts, false) of
                        true ->
                            case whereis(nestd_router) of
                                undefined -> ok;
                                Router ->
                                    Router ! {cell_up,
                                              {App, Class, Id},
                                              self()}
                            end;
                        false -> ok
                    end,
                    {ok, resident, D, [{state_timeout, Idle, idle}]};
                {error, Reason} -> {stop, {shutdown, {persist_refused, Reason}}}
            end;
        {error, Reason} ->
            {stop, {shutdown, {constructor_failed, Class, Id, Reason}}}
    end.

%% Persisted state shape: a map whose core fields, when
%% present, have the right types. Anything else is corrupt:
%% normalising it into a fresh state would silently resurrect
%% the cell at count 0 over its real history.
valid_state(S) when is_map(S) ->
    Count = maps:get(count, S, 0),
    Acts = maps:get(activations, S, 0),
    is_integer(Count) andalso Count >= 0 andalso
    is_integer(Acts) andalso Acts >= 0 andalso
    is_list(maps:get(messages, S, [])) andalso
    is_list(maps:get(inbox, S, []));
valid_state(_) -> false.

normalize(S) when is_map(S) ->
    S#{count => maps:get(count, S, 0),
       messages => maps:get(messages, S, []),
       inbox => maps:get(inbox, S, []),
       activations => maps:get(activations, S, 0)};
normalize(_) -> #{count => 0, messages => [], inbox => [],
                  activations => 0}.

handle_event({call, From}, {message, {nestd_alarm, DeliveryId, Msg}},
             resident, D = #{state := S}) ->
    %% Idempotent alarm delivery (waker fire-then-delete may
    %% redeliver after a crash): same delivery id counts once.
    Seen = maps:get(seen_alarms, S, []),
    case lists:member(DeliveryId, Seen) of
        true ->
            {keep_state, D, [{reply, From, {ok, S}},
                             {state_timeout, maps:get(idle, D), idle}]};
        false ->
            S1 = S#{seen_alarms => cap_list(Seen ++ [DeliveryId], 100)},
            handle_event({call, From}, {message, Msg}, resident,
                         D#{state := S1})
    end;
handle_event({call, From}, {message, Msg}, resident, D = #{state := S}) ->
    Cap = application:get_env(nestd, cell_history_cap, 1000),
    Entry = history_entry(Msg),
    {Messages, Inbox} =
        trim_history(cap_list(maps:get(messages, S) ++ [Entry], Cap),
                     cap_list(maps:get(inbox, S) ++ [Entry], Cap)),
    S2 = S#{count := maps:get(count, S) + 1,
            messages := Messages,
            inbox := Inbox},
    D2 = D#{state := S2},
    case persist(D2) of
        ok ->
            catch nestd_telemetry:inc(cell_messages),
            {keep_state, D2, [{reply, From, {ok, S2}},
                              {state_timeout, maps:get(idle, D), idle}]};
        {error, Reason} ->
            %% Fenced mid-message: reply is an error, never a
            %% success for an unpersisted write; cell stops.
            {stop_and_reply, {shutdown, {persist_refused, Reason}},
             [{reply, From, {error, {persist_refused, Reason}}}], D2}
    end;
handle_event({call, From}, get_state, resident, D) ->
    {keep_state, D, [{reply, From, {ok, maps:get(state, D)}},
                     {state_timeout, maps:get(idle, D), idle}]};
handle_event({call, From}, activation_count, resident, D) ->
    {keep_state, D,
     [{reply, From, {ok, maps:get(activations, maps:get(state, D), 0)}},
      {state_timeout, maps:get(idle, D), idle}]};
handle_event(cast, {set_alarm, Ms}, resident, D)
  when is_integer(Ms), Ms >= 0 ->
    %% Persist a fleet waker hint too: if this cell sheds/dies,
    %% the waker still fires it (exactly the alarm contract).
    case maps:get(app, D) of
        "default" ->
            _ = (catch nestd_waker:set_hint(
                         maps:get(class, D), maps:get(id, D),
                         erlang:system_time(millisecond) + Ms,
                         <<"alarm">>));
        _ -> ok
    end,
    erlang:send_after(Ms, self(), alarm_fire),
    {keep_state, D, [{state_timeout, maps:get(idle, D) + Ms, idle}]};
handle_event(cast, {set_alarm, _BadMs}, resident, D) ->
    {keep_state, D};
handle_event({call, From}, shed, resident, D) ->
    persist(D), {stop_and_reply, normal, [{reply, From, ok}], D};
handle_event(cast, shed, resident, D) ->
    persist(D), {stop, normal};
handle_event(info, renew_ownership, resident, D) ->
    case nestd_fleet:renew_cell(maps:get(app, D), maps:get(class, D),
                                maps:get(id, D), maps:get(epoch, D, 0)) of
        ok -> schedule_renew(),
              %% Do not reset idle state_timeout: renew is not
              %% activity, else short TTL keeps cells resident.
              {keep_state, D};
        {error, Reason} when Reason =:= ownership_lost;
                              Reason =:= no_owner ->
            %% Self-fence: ownership lost, stop without persisting.
            {stop, {shutdown, {self_fenced, Reason}}, D#{fenced => true}};
        {error, {owned_by, _, _} = Reason} ->
            {stop, {shutdown, {self_fenced, Reason}}, D#{fenced => true}};
        {error, _Transient} ->
            %% Store contention/timeout is not ownership loss:
            %% retry soon; the guarded persist still fences us
            %% if ownership actually expires meanwhile.
            erlang:send_after(250, self(), renew_ownership),
            {keep_state, D}
    end;
handle_event(info, alarm_fire, resident, D = #{state := S}) ->
    _ = (catch nestd_waker:delete_hint(maps:get(class, D),
                                       maps:get(id, D))),
    Cap = application:get_env(nestd, cell_history_cap, 1000),
    {Messages, Inbox} =
        trim_history(cap_list(maps:get(messages, S) ++ [<<"alarm">>],
                              Cap),
                     maps:get(inbox, S)),
    S2 = S#{messages := Messages, inbox := Inbox},
    D2 = D#{state := S2}, persist(D2),
    {keep_state, D2, [{state_timeout, maps:get(idle, D), idle}]};
handle_event(state_timeout, idle, resident, D) ->
    persist(D), {stop, normal};
handle_event(_, _, _, D) -> {keep_state, D}.

%% State backend: app env cell_state_backend = term (default,
%% store file) | sqlite (nestd_cell_state, term fallback when
%% sqlite3 is absent). SQLite file: <store_dir>/cell-state.db.
load_state(App, Class, Id) ->
    Default = #{count => 0, messages => [], inbox => [], activations => 0},
    case application:get_env(nestd, cell_state_backend, term) of
        sqlite ->
            case nestd_cell_state:load(sqlite_path(),
                                         key(App, Class, Id)) of
                {ok, S, _Backend} ->
                    case valid_state(S) of
                        true -> S;
                        false -> error({corrupt_cell_state,
                                        key(App, Class, Id)})
                    end;
                not_found -> Default;
                {error, _} = E -> error(E)
            end;
        _ ->
            case nestd_fleet:read_state_guarded_app(App, Class, Id) of
                {ok, _Epoch, S} when is_map(S),
                                     is_map_key(count, S),
                                     is_map_key(messages, S) ->
                    case valid_state(S) of
                        true -> S;
                        false -> load_mirror(App, Class, Id,
                                             Default)
                    end;
                %% Guarded payload may be gate-proof ack data,
                %% not cell state: fall back to plain mirror.
                _ -> load_mirror(App, Class, Id, Default)
            end
    end.

load_mirror(App, Class, Id, Default) ->
    Key = key(App, Class, Id),
    case nestd_store:get(Key) of
        {ok, _V, S} ->
            case valid_state(S) of
                true -> S;
                false -> error({corrupt_cell_state, Key})
            end;
        not_found -> Default;
        {error, _} = E -> error(E)
    end.

sqlite_path() -> filename:join(nestd_store:dir(), "cell-state.db").

persist(D = #{app := A, class := C, id := I, state := S}) ->
    case maps:get(fenced, D, false) of
        true -> {error, self_fenced};
        false ->
            case application:get_env(nestd, cell_state_backend, term) of
                sqlite ->
                    case nestd_fleet:write_state_guarded_app(
                           A, C, I, maps:get(epoch, D, 0), S) of
                        {ok, _} ->
                            {ok, _} = nestd_cell_state:save(
                                        sqlite_path(), key(A, C, I), S),
                            ok;
                        {error, _} = E -> E
                    end;
                _ ->
                    case nestd_fleet:write_state_guarded_app(
                           A, C, I, maps:get(epoch, D, 0), S) of
                        {ok, _} ->
                            %% Plain mirror for peek/legacy readers,
                            %% only after the guarded write landed.
                            {ok, _} = nestd_store:put(key(A, C, I), S),
                            ok;
                        {error, _} = E -> E
                    end
            end
    end.

schedule_renew() ->
    %% Jittered ttl/3..2ttl/3: thousands of resident cells must
    %% not renew ownership in lockstep and storm the store lock.
    Ttl = application:get_env(nestd, lease_ttl_ms, 10000),
    Base = max(10, Ttl div 3),
    erlang:send_after(Base + rand:uniform(Base), self(),
                      renew_ownership),
    ok.

cap_list(L, Cap) when length(L) =< Cap -> L;
cap_list(L, Cap) -> lists:nthtail(length(L) - Cap, L).

%% History is bounded by bytes as well as count:
%% cell_history_max_bytes (default 1MiB) caps the combined
%% external size of messages+inbox, trimming oldest first.
%% A single message larger than the cap still counts, but
%% history stores only a small placeholder with its byte
%% size -- never the full term, and never twice.
history_max_bytes() ->
    case application:get_env(nestd, cell_history_max_bytes,
                             1048576) of
        I when is_integer(I), I > 0 -> I;
        _ -> 1048576
    end.

history_entry(Msg) ->
    Size = erlang:external_size(Msg),
    case Size > history_max_bytes() of
        true -> #{<<"truncated">> => true, <<"bytes">> => Size};
        false -> Msg
    end.

trim_history(Messages, Inbox) ->
    Cap = history_max_bytes(),
    Ms = [{erlang:external_size(E), E} || E <- Messages],
    Is = [{erlang:external_size(E), E} || E <- Inbox],
    MTotal = lists:sum([N || {N, _} <- Ms]),
    ITotal = lists:sum([N || {N, _} <- Is]),
    {Ms2, Is2} = trim_sized(Ms, Is, MTotal, ITotal, Cap),
    {[E || {_, E} <- Ms2], [E || {_, E} <- Is2]}.

%% Drop oldest from the byte-heavier list until the combined
%% size fits; keep at least the newest entry of each list.
trim_sized(Ms, Is, MTotal, ITotal, Cap)
  when MTotal + ITotal =< Cap ->
    {Ms, Is};
trim_sized(Ms, Is, _MTotal, _ITotal, _Cap)
  when length(Ms) =< 1, length(Is) =< 1 ->
    %% Still over with one entry each (tiny cap / legacy huge
    %% entries): placeholders, not dropping the newest.
    {[{0, history_entry(E)} || {_, E} <- Ms],
     [{0, history_entry(E)} || {_, E} <- Is]};
trim_sized(Ms, Is, MTotal, ITotal, Cap) ->
    case MTotal >= ITotal andalso length(Ms) > 1 of
        true ->
            [{N, _} | Rest] = Ms,
            trim_sized(Rest, Is, MTotal - N, ITotal, Cap);
        false when length(Is) > 1 ->
            [{N, _} | Rest] = Is,
            trim_sized(Ms, Rest, MTotal, ITotal - N, Cap);
        false ->
            [{N, _} | Rest] = Ms,
            trim_sized(Rest, Is, MTotal - N, ITotal, Cap)
    end.

norm(B) when is_binary(B) -> binary_to_list(B);
norm(A) when is_atom(A) -> atom_to_list(A);
norm(L) when is_list(L) -> L.

%% Hot upgrade: migrate older state/data shapes in place.
%% Fills defaults for keys added after the old version and
%% stamps data version 2; unknown keys are preserved.
code_change(_OldVsn, StateName, D, _Extra) when is_map(D) ->
    S = normalize(maps:get(state, D, #{})),
    D2 = D#{app => maps:get(app, D, "default"),
            class => maps:get(class, D, "default"),
            id => maps:get(id, D, "default"),
            state => S,
            idle => maps:get(idle, D,
                             application:get_env(nestd, idle_ms, 60000)),
            version => 2},
    {ok, StateName, D2};
code_change(_OldVsn, StateName, D, _Extra) ->
    {ok, StateName, D}.

terminate(_Reason, _State, D) when is_map(D) ->
    case maps:is_key(state, D) of
        true -> persist(D);
        false -> ok
    end,
    ok;
terminate(_Reason, _State, _D) -> ok.
