%% Load shedding: bounded in-flight permits per key. acquire past
%% the limit sheds immediately with a typed error (no queueing).
-module(nestd_backpressure).
-behaviour(gen_server).
-export([start_link/0, acquire/1, acquire/2, release/1, in_flight/1,
         set_limit/2, run/2, run/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).
start_link() ->
    case nestd_features:check(backpressure) of
        ok -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []);
        {error,_}=E -> E
    end.
acquire(Key) -> acquire(Key, 100).
acquire(Key, Limit) ->
    case nestd_features:check(backpressure) of
        ok -> gen_server:call(?MODULE, {acquire, Key, Limit, self()});
        {error,_}=E -> E
    end.
release(Key) ->
    case whereis(?MODULE) of
        undefined -> ok;
        _ -> gen_server:call(?MODULE, {release, Key, self()})
    end.
in_flight(Key) ->
    case nestd_features:check(backpressure) of
        ok -> gen_server:call(?MODULE, {in_flight, Key});
        {error,_}=E -> E
    end.
set_limit(Key, Limit) ->
    case nestd_features:check(backpressure) of
        ok -> gen_server:call(?MODULE, {set_limit, Key, Limit});
        {error,_}=E -> E
    end.
run(Key, Fun) -> run(Key, 100, Fun).
run(Key, Limit, Fun) ->
    case acquire(Key, Limit) of
        ok -> try Fun() after release(Key) end;
        {error,_}=E -> E
    end.
init([]) -> {ok, #{counts => #{}, limits => #{}, holders => #{}}}.
handle_call({acquire, Key, Limit, Pid}, _From, S) ->
    Counts = maps:get(counts, S), Limits = maps:get(limits, S),
    Eff = maps:get(Key, Limits, Limit), Cur = maps:get(Key, Counts, 0),
    case Cur >= Eff of
        true -> {reply, {error, {shed, Key, Cur, Eff}}, S};
        false ->
            erlang:monitor(process, Pid),
            Holders = maps:get(holders, S),
            {reply, ok, S#{counts := Counts#{Key => Cur + 1},
                           holders := Holders#{Pid => [Key | maps:get(Pid, Holders, [])]}}}
    end;
handle_call({release, Key, Pid}, _From, S) ->
    {reply, ok, dec(Key, Pid, S)};
handle_call({in_flight, Key}, _From, S) ->
    {reply, {ok, maps:get(Key, maps:get(counts, S), 0)}, S};
handle_call({set_limit, Key, Limit}, _From, S) ->
    {reply, ok, S#{limits := (maps:get(limits, S))#{Key => Limit}}};
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info({'DOWN', _, process, Pid, _}, S) ->
    Keys = maps:get(Pid, maps:get(holders, S), []),
    S2 = lists:foldl(fun(K, Acc) -> dec(K, Pid, Acc) end, S, Keys),
    {noreply, S2};
handle_info(_, S) -> {noreply, S}.
dec(Key, Pid, S) ->
    Counts = maps:get(counts, S), Holders = maps:get(holders, S),
    Cur = max(0, maps:get(Key, Counts, 0) - 1),
    Keys = lists:delete(Key, maps:get(Pid, Holders, [])),
    S#{counts := Counts#{Key => Cur}, holders := Holders#{Pid => Keys}}.
