%% Fleet alarm waker: hints in store alarms/<class>/<id>
%% {at_ms,msg}; single-waker lease; due alarm claimed by CAS
%% (mark fired) before firing, so it fires exactly once.
-module(nestd_waker).
-behaviour(gen_server).
-export([start_link/0, set_hint/4, scan_now/0, hints/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
set_hint(Class, Id, AtMs, Msg) ->
    nestd_store:put(key(Class, Id),
                      #{at_ms => AtMs, msg => Msg, fired => false}), ok.
scan_now() -> gen_server:call(?MODULE, scan).
hints() -> nestd_store:list("alarms").

key(C, I) -> "alarms/" ++ C ++ "/" ++ I.

init([]) ->
    erlang:send_after(1000, self(), scan_tick),
    {ok, #{}}.
handle_call(scan, _From, S) -> {reply, do_scan(), S};
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(scan_tick, S) ->
    do_scan(), erlang:send_after(1000, self(), scan_tick), {noreply, S};
handle_info(_, S) -> {noreply, S}.

do_scan() ->
    case acquire_waker() of
        {error, _} -> {ok, 0};
        ok ->
            Now = erlang:system_time(millisecond),
            Keys = nestd_store:list("alarms"),
            Fired = [K || K <- Keys, maybe_fire(K, Now)],
            {ok, length(Fired)}
    end.

acquire_waker() ->
    Node = nestd_fleet:node_id(),
    Now = erlang:system_time(millisecond),
    Rec = #{node => Node, expires_ms => Now + 5000},
    case nestd_store:get("fleet/waker") of
        not_found ->
            case nestd_store:put_cas("fleet/waker", Rec, none) of
                {ok, _} -> ok; {error, conflict} -> {error, held} end;
        {ok, Ver, #{node := Node}} ->
            case nestd_store:put_cas("fleet/waker", Rec, Ver) of
                {ok, _} -> ok; {error, conflict} -> {error, held} end;
        {ok, Ver, #{expires_ms := Exp}} when Exp =< Now ->
            case nestd_store:put_cas("fleet/waker", Rec, Ver) of
                {ok, _} -> ok; {error, conflict} -> {error, held} end;
        _ -> {error, held}
    end.

maybe_fire(Key, Now) ->
    case nestd_store:get(Key) of
        {ok, Ver, #{at_ms := At, msg := Msg, fired := false}} when At =< Now ->
            %% Claim first via CAS: exactly one waker wins.
            Claim = #{at_ms => At, msg => Msg, fired => true},
            case nestd_store:put_cas(Key, Claim, Ver) of
                {ok, _} ->
                    ["alarms", Class, Id] = string:split(Key, "/", all),
                    catch nestd_router:send(Class, Id, Msg),
                    true;
                {error, conflict} -> false
            end;
        _ -> false
    end.
