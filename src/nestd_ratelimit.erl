%% Token-bucket rate limit per key (burst capacity, refill/sec).
-module(nestd_ratelimit).
-behaviour(gen_server).
-export([start_link/0, allow/1, allow/2, allow/3, tokens/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).
start_link() ->
    case nestd_features:check(ratelimit) of
        ok -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []);
        {error,_}=E -> E
    end.
allow(Key) -> allow(Key, 10, 10).
allow(Key, Capacity) -> allow(Key, Capacity, Capacity).
allow(Key, Capacity, RefillPerSec) ->
    case nestd_features:check(ratelimit) of
        ok -> gen_server:call(?MODULE, {allow, Key, Capacity, RefillPerSec});
        {error,_}=E -> E
    end.
tokens(Key, Capacity, RefillPerSec) ->
    case nestd_features:check(ratelimit) of
        ok -> gen_server:call(?MODULE, {tokens, Key, Capacity, RefillPerSec});
        {error,_}=E -> E
    end.
init([]) -> {ok, #{}}.
handle_call({allow, Key, Cap, Rate}, _From, S) ->
    {Tokens, S2} = refill(Key, Cap, Rate, S),
    case Tokens >= 1.0 of
        true -> {reply, ok, store(Key, Tokens - 1.0, S2)};
        false -> {reply, {error, {rate_limited, Key}}, store(Key, Tokens, S2)}
    end;
handle_call({tokens, Key, Cap, Rate}, _From, S) ->
    {Tokens, S2} = refill(Key, Cap, Rate, S),
    {reply, {ok, Tokens}, store(Key, Tokens, S2)};
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.
refill(Key, Cap, Rate, S) ->
    Now = erlang:monotonic_time(millisecond),
    {Tokens, Last} = maps:get(Key, S, {float(Cap), Now}),
    Gained = (Now - Last) * Rate / 1000.0,
    {min(float(Cap), Tokens + Gained), S#{Key => {Tokens, Now}}}.
store(Key, Tokens, S) ->
    {_T, Last} = maps:get(Key, S), S#{Key => {Tokens, Last}}.
