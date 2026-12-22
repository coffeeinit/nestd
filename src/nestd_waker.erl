%% Fleet alarm waker: hints in the fleet backend store (bucket in
%% fleet mode, local store single-node) alarms/<class>/<id>
%% {at_ms,msg,fired,id}; single-waker lease in the same backend.
%% v1.2.1: fire-then-delete with an idempotent delivery id (cell
%% dedups {nestd_alarm, Id, Msg}), so a crash between fire and
%% delete redelivers harmlessly instead of losing the alarm;
%% fired hints are deleted, not left marked forever.
-module(nestd_waker).
-behaviour(gen_server).
-export([start_link/0, set_hint/4, scan_now/0, hints/0, delete_hint/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
set_hint(_Class, _Id, AtMs, _Msg)
  when not is_integer(AtMs); AtMs < 0 ->
    {error, {invalid_alarm_ms, AtMs}};
set_hint(Class, Id, _AtMs, _Msg)
  when not is_list(Class); not is_list(Id);
       Class =:= ""; Id =:= "" ->
    {error, {invalid_alarm_target, {Class, Id}}};
set_hint(Class, Id, AtMs, Msg) ->
    case {lists:member($/, Class), lists:member($/, Id)} of
        {false, false} -> set_hint_valid(Class, Id, AtMs, Msg);
        _ -> {error, {invalid_alarm_target, {Class, Id}}}
    end.
set_hint_valid(Class, Id, AtMs, Msg) ->
    Rec = #{at_ms => AtMs, msg => Msg, fired => false,
            id => delivery_id(Class, Id, AtMs)},
    case put_cas_retry(key(Class, Id), Rec) of
        {ok, _} ->
            index_add(key(Class, Id)),
            %% Wake at the deadline, not only on the 1s scan tick
            %% (tick phase made sub-second alarms flaky/late).
            Delay = max(0, AtMs - erlang:system_time(millisecond)),
            spawn(fun() -> timer:sleep(Delay),
                           _ = (catch scan_now()), ok end),
            ok;
        {error, _} = E -> E
    end.
delete_hint(Class, Id) ->
    _ = nestd_fleet:store_delete(key(Class, Id)),
    index_remove(key(Class, Id)),
    ok.
scan_now() -> gen_server:call(?MODULE, scan).
hints() -> [K || K <- index_keys(), K =/= "alarms/index"].

key(C, I) -> "alarms/" ++ C ++ "/" ++ I.
delivery_id(C, I, AtMs) ->
    iolist_to_binary([C, "/", I, "@", integer_to_binary(AtMs)]).

%% Hint index (bucket has no list): alarms/index = [Key].
index_keys() ->
    case nestd_fleet:store_get("alarms/index") of
        {ok, _V, Keys} when is_list(Keys) -> Keys;
        _ ->
            case nestd_fleet:backend() of
                local -> nestd_store:list("alarms");
                _ -> []
            end
    end.
index_add(Key) -> index_update(fun(Ks) -> lists:usort([Key | Ks]) end).
index_remove(Key) -> index_update(fun(Ks) -> lists:delete(Key, Ks) end).
index_update(Fun) -> index_update(Fun, 20).
index_update(_Fun, 0) -> ok;
index_update(Fun, N) ->
    {Expected, Keys} = case nestd_fleet:store_get("alarms/index") of
                           {ok, V, Ks} when is_list(Ks) -> {V, Ks};
                           {error, {corrupt, _}} ->
                               %% Repair a corrupt index instead of
                               %% CAS-conflicting against it forever
                               %% (bucket mode has no list fallback,
                               %% so a stuck index loses every hint).
                               _ = nestd_fleet:store_delete(
                                     "alarms/index"),
                               {none, []};
                           _ -> {none, []}
                       end,
    New = Fun(Keys),
    case New =:= Keys of
        true -> ok;
        false ->
            case nestd_fleet:store_put_cas("alarms/index", New, Expected) of
                {ok, _} -> ok;
                {error, conflict} -> index_update(Fun, N - 1);
                _ -> ok
            end
    end.

put_cas_retry(Key, Rec) -> put_cas_retry(Key, Rec, 20).
put_cas_retry(_Key, _Rec, 0) -> {error, conflict};
put_cas_retry(Key, Rec, N) ->
    Expected = case nestd_fleet:store_get(Key) of
                   {ok, V, _} -> V;
                   not_found -> none;
                   {error, _} = E -> E
               end,
    case Expected of
        {error, _} = Err -> Err;
        _ ->
            case nestd_fleet:store_put_cas(Key, Rec, Expected) of
                {ok, _} = Ok -> Ok;
                {error, conflict} -> put_cas_retry(Key, Rec, N - 1);
                {error, _} = Err2 -> Err2
            end
    end.

init([]) ->
    erlang:send_after(1000, self(), scan_tick),
    {ok, #{}}.
handle_call(scan, _From, S) -> {reply, do_scan(), S};
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(scan_tick, S) ->
    _ = (catch do_scan()),
    erlang:send_after(1000, self(), scan_tick), {noreply, S};
handle_info(_, S) -> {noreply, S}.

do_scan() ->
    case acquire_waker() of
        {error, _} -> {ok, 0};
        ok ->
            Now = erlang:system_time(millisecond),
            Keys = [K || K <- hints(), K =/= "alarms/index"],
            Fired = [K || K <- Keys, maybe_fire(K, Now)],
            {ok, length(Fired)}
    end.

acquire_waker() ->
    Node = nestd_fleet:node_id(),
    Now = erlang:system_time(millisecond),
    Rec = #{node => Node, expires_ms => Now + 5000},
    case nestd_fleet:store_get("fleet/waker") of
        not_found -> cas_waker(Rec, none);
        {ok, Ver, #{node := Node}} -> cas_waker(Rec, Ver);
        {ok, Ver, #{expires_ms := Exp}} when Exp =< Now ->
            cas_waker(Rec, Ver);
        _ -> {error, held}
    end.
cas_waker(Rec, Expected) ->
    case nestd_fleet:store_put_cas("fleet/waker", Rec, Expected) of
        {ok, _} -> ok;
        _ -> {error, held}
    end.

maybe_fire(Key, Now) ->
    case nestd_fleet:store_get(Key) of
        {ok, _Ver, Rec = #{at_ms := At, msg := Msg}} when At =< Now ->
            case string:split(Key, "/", all) of
                ["alarms", Class, Id] ->
                    %% Resident cell's own timer owns the alarm;
                    %% it deletes the hint when it fires.
                    Resident = lists:member(
                                 {Class, Id},
                                 (catch nestd_router:list_resident())),
                    case Resident of
                        true -> false;
                        false ->
                            DeliveryId = maps:get(
                                           id, Rec,
                                           delivery_id(Class, Id, At)),
                            %% Fire FIRST, then delete: crash in
                            %% between redelivers the same id and
                            %% the cell dedups it.
                            case (catch nestd_router:send(
                                          Class, Id,
                                          {nestd_alarm, DeliveryId, Msg})) of
                                {ok, _State} ->
                                    _ = nestd_fleet:store_delete(Key),
                                    index_remove(Key),
                                    true;
                                _ -> false
                            end
                    end;
                _ -> false
            end;
        _ -> false
    end.
