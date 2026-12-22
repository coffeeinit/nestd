%% Circuit breaker per key: closed -> open after N consecutive
%% failures -> half-open probe after cooldown -> closed on success.
-module(nestd_breaker).
-behaviour(gen_server).
-export([start_link/0, call/2, call/3, state/1, reset/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).
start_link() ->
    case nestd_features:check(breaker) of
        ok -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []);
        {error,_}=E -> E
    end.
call(Key, Fun) -> call(Key, Fun, #{}).
call(Key, Fun, Opts) ->
    case nestd_features:check(breaker) of
        {error,_}=E -> E;
        ok ->
            Threshold = maps:get(threshold, Opts, 3),
            Cooldown = maps:get(cooldown_ms, Opts, 1000),
            case gen_server:call(?MODULE, {admit, Key, Cooldown}) of
                {error,_}=E -> E;
                ok ->
                    Result = try Fun() catch C:R -> {error, {crashed, C, R}} end,
                    Ok = case Result of {error,_} -> false; _ -> true end,
                    gen_server:call(?MODULE, {record, Key, Ok, Threshold}),
                    Result
            end
    end.
state(Key) ->
    case nestd_features:check(breaker) of
        ok -> gen_server:call(?MODULE, {state, Key});
        {error,_}=E -> E
    end.
reset(Key) ->
    case nestd_features:check(breaker) of
        ok -> gen_server:call(?MODULE, {reset, Key});
        {error,_}=E -> E
    end.
init([]) -> {ok, #{}}.
handle_call({admit, Key, Cooldown}, _From, S) ->
    E = maps:get(Key, S, #{fails => 0, state => closed, opened_at => 0}),
    Now = erlang:monotonic_time(millisecond),
    Cooling = Now - maps:get(opened_at, E) < Cooldown,
    case maps:get(state, E) of
        open when Cooling ->
            {reply, {error, {circuit_open, Key}}, S};
        open ->
            {reply, ok, S#{Key => E#{state := half_open}}};
        _ -> {reply, ok, S}
    end;
handle_call({record, Key, true, _T}, _From, S) ->
    {reply, ok, S#{Key => #{fails => 0, state => closed, opened_at => 0}}};
handle_call({record, Key, false, Threshold}, _From, S) ->
    E = maps:get(Key, S, #{fails => 0, state => closed, opened_at => 0}),
    Fails = maps:get(fails, E) + 1,
    E2 = case Fails >= Threshold orelse maps:get(state, E) =:= half_open of
             true -> E#{fails := Fails, state := open,
                        opened_at := erlang:monotonic_time(millisecond)};
             false -> E#{fails := Fails}
         end,
    {reply, ok, S#{Key => E2}};
handle_call({state, Key}, _From, S) ->
    E = maps:get(Key, S, #{fails => 0, state => closed}),
    {reply, {ok, maps:get(state, E), maps:get(fails, E)}, S};
handle_call({reset, Key}, _From, S) -> {reply, ok, maps:remove(Key, S)};
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.
