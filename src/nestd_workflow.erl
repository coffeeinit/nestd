%% Durable workflows: named step lists, advance on step_done,
%% {sleep, Ms} steps wait via timer, {wait_event, Name} and
%% {wait_event, Name, TimeoutMs} steps wait for signal/3 (early
%% signals are buffered and consumed when the wait is reached),
%% state persisted, resume on restart.
-module(nestd_workflow).
-behaviour(gen_statem).
-export([start_link/0, start/2, step_done/1, status/1, signal/3,
         event/3]).
-export([callback_mode/0, init/1, handle_event/4]).

start_link() -> gen_statem:start_link({local, ?MODULE}, ?MODULE, [], []).
start(Id, Steps) -> gen_statem:call(?MODULE, {start, Id, Steps}).
step_done(Id) -> gen_statem:call(?MODULE, {step_done, Id}).
status(Id) -> gen_statem:call(?MODULE, {status, Id}).
signal(Id, Name, Payload) -> gen_statem:call(?MODULE, {signal, Id, Name, Payload}).
event(Id, Name, Payload) -> signal(Id, Name, Payload).

callback_mode() -> handle_event_function.
key() -> "workflows/state".
init([]) ->
    M = case nestd_store:get(key()) of {ok, _V, S} -> S; not_found -> #{} end,
    {ok, running, M}.

save(M) -> nestd_store:put(key(), M), ok.

handle_event({call, From}, {start, Id, Steps}, running, M) ->
    W = #{steps => Steps, done => [], status => running, signals => #{}},
    M2 = M#{Id => W}, save(M2),
    {keep_state, M2, [{reply, From, ok}, {next_event, internal, {advance, Id}}]};
handle_event(internal, {advance, Id}, running, M) ->
    case maps:get(Id, M, none) of
        #{steps := [{sleep, Ms} | Rest], done := Done} = W ->
            erlang:send_after(Ms, self(), {wake, Id}),
            M2 = M#{Id := W#{steps := Rest, done := Done ++ [sleep],
                             status := sleeping}},
            save(M2), {keep_state, M2};
        #{steps := [{wait_event, Name} | _]} = W ->
            advance_wait(Id, Name, none, W, M);
        #{steps := [{wait_event, Name, TimeoutMs} | _]} = W ->
            advance_wait(Id, Name, TimeoutMs, W, M);
        #{steps := []} = W ->
            M2 = M#{Id := W#{status := completed}}, save(M2), {keep_state, M2};
        _ -> {keep_state, M}
    end;
handle_event(info, {wake, Id}, running, M) ->
    case maps:get(Id, M, none) of
        none -> {keep_state, M};
        W -> M2 = M#{Id := W#{status := running}}, save(M2),
             {keep_state, M2, [{next_event, internal, {advance, Id}}]}
    end;
handle_event(info, {event_timeout, Id, Name, Token}, running, M) ->
    case maps:get(Id, M, none) of
        #{status := waiting, waiting_for := Name, wait_token := Token,
          steps := [_Wait | Rest], done := Done} = W ->
            M2 = M#{Id := W#{steps := Rest,
                             done := Done ++ [{event_timeout, Name}],
                             status := running, waiting_for => none}},
            save(M2),
            {keep_state, M2, [{next_event, internal, {advance, Id}}]};
        _ -> {keep_state, M}
    end;
handle_event({call, From}, {signal, Id, Name, Payload}, running, M) ->
    case maps:get(Id, M, none) of
        none -> {keep_state, M, [{reply, From, {error, unknown}}]};
        #{status := waiting, waiting_for := Name,
          steps := [_Wait | Rest], done := Done} = W ->
            M2 = M#{Id := W#{steps := Rest,
                             done := Done ++ [{event, Name, Payload}],
                             status := running, waiting_for => none}},
            save(M2),
            {keep_state, M2, [{reply, From, ok},
                              {next_event, internal, {advance, Id}}]};
        W ->
            Signals = maps:get(signals, W, #{}),
            M2 = M#{Id := W#{signals => Signals#{Name => Payload}}},
            save(M2),
            {keep_state, M2, [{reply, From, {ok, buffered}}]}
    end;
handle_event({call, From}, {step_done, Id}, running, M) ->
    case maps:get(Id, M, none) of
        none -> {keep_state, M, [{reply, From, {error, unknown}}]};
        #{steps := [{sleep, _} | _]} ->
            {keep_state, M, [{reply, From, {error, sleeping}}]};
        #{steps := [{wait_event, _} | _]} ->
            {keep_state, M, [{reply, From, {error, waiting_for_event}}]};
        #{steps := [{wait_event, _, _} | _]} ->
            {keep_state, M, [{reply, From, {error, waiting_for_event}}]};
        #{steps := [Step | Rest], done := Done} = W ->
            M2 = M#{Id := W#{steps := Rest, done := Done ++ [Step],
                             status := running}},
            save(M2),
            {keep_state, M2, [{reply, From, ok},
                              {next_event, internal, {advance, Id}}]};
        #{steps := []} -> {keep_state, M, [{reply, From, {error, completed}}]}
    end;
handle_event({call, From}, {status, Id}, running, M) ->
    {keep_state, M, [{reply, From, maps:get(Id, M, not_found)}]};
handle_event(_, _, _, M) -> {keep_state, M}.

advance_wait(Id, Name, TimeoutMs, W, M) ->
    Signals = maps:get(signals, W, #{}),
    case maps:take(Name, Signals) of
        {Payload, Signals2} ->
            [_Wait | Rest] = maps:get(steps, W),
            M2 = M#{Id := W#{steps := Rest, signals => Signals2,
                             done := maps:get(done, W) ++
                                     [{event, Name, Payload}],
                             status := running, waiting_for => none}},
            save(M2),
            {keep_state, M2, [{next_event, internal, {advance, Id}}]};
        error ->
            Token = make_ref(),
            case TimeoutMs of
                none -> ok;
                Ms -> erlang:send_after(Ms, self(),
                                        {event_timeout, Id, Name, Token})
            end,
            M2 = M#{Id := W#{status := waiting, waiting_for => Name,
                             wait_token => Token}},
            save(M2), {keep_state, M2}
    end.
