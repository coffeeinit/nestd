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
    case nestd_store:get(key()) of
        not_found -> {ok, running, #{}};
        {ok, _V, M} when is_map(M) ->
            case valid_state(M) of
                true -> {ok, running, M, resume_actions(M)};
                false -> {stop, {corrupt_workflow_state, bad_shape}}
            end;
        {ok, _V, _Other} -> {stop, {corrupt_workflow_state, bad_shape}};
        {error, _} = E -> {stop, {corrupt_workflow_state, E}}
    end.

%% Persisted shape check: a corrupt/wrong-shape state file is a
%% typed boot failure, never a case_clause crash loop and never
%% silently replaced by an empty map (which would lose every
%% workflow on the next save).
valid_state(M) ->
    lists:all(fun({_Id, W}) ->
                  is_map(W) andalso is_list(maps:get(steps, W, none))
                      andalso is_list(maps:get(done, W, none))
                      andalso is_atom(maps:get(status, W, none))
              end, maps:to_list(M)).

%% Resume on restart: sleep/wait timers are process-local, so
%% re-arm them from the persisted deadlines (legacy states
%% without a deadline wake immediately / re-arm the full wait
%% timeout). Workflows left mid-advance get an advance event.
resume_actions(M) ->
    Now = erlang:system_time(millisecond),
    lists:flatmap(
      fun({Id, W}) ->
          case {maps:get(status, W), maps:get(steps, W)} of
              {sleeping, _} ->
                  Ms = remaining(maps:get(sleep_deadline_ms, W, Now), Now),
                  erlang:send_after(Ms, self(), {wake, Id}), [];
              {waiting, [{wait_event, Name, TimeoutMs} | _]}
                when is_integer(TimeoutMs), TimeoutMs >= 0 ->
                  Ms = remaining(maps:get(wait_deadline_ms, W,
                                          Now + TimeoutMs), Now),
                  erlang:send_after(Ms, self(),
                                    {event_timeout, Id, Name,
                                     maps:get(wait_token, W, none)}),
                  [];
              {running, [{sleep, _} | _]} ->
                  [{next_event, internal, {advance, Id}}];
              {running, [{wait_event, _} | _]} ->
                  [{next_event, internal, {advance, Id}}];
              {running, [{wait_event, _, _} | _]} ->
                  [{next_event, internal, {advance, Id}}];
              {running, []} ->
                  [{next_event, internal, {advance, Id}}];
              _ -> []
          end
      end, maps:to_list(M)).

remaining(Deadline, Now) when is_integer(Deadline) ->
    max(0, Deadline - Now);
remaining(_, _) -> 0.

save(M) -> nestd_store:put(key(), M), ok.

handle_event({call, From}, {start, _Id, Steps}, running, M)
  when not is_list(Steps) ->
    {keep_state, M, [{reply, From, {error, {invalid_steps, Steps}}}]};
handle_event({call, From}, {start, Id, Steps}, running, M) ->
    W = #{steps => Steps, done => [], status => running, signals => #{}},
    M2 = M#{Id => W}, save(M2),
    {keep_state, M2, [{reply, From, ok}, {next_event, internal, {advance, Id}}]};
handle_event(internal, {advance, Id}, running, M) ->
    case maps:get(Id, M, none) of
        #{steps := [{sleep, 0} | Rest], done := Done} = W ->
            M2 = M#{Id := W#{steps := Rest, done := Done ++ [sleep],
                             status := running}},
            save(M2),
            {keep_state, M2, [{next_event, internal, {advance, Id}}]};
        #{steps := [{sleep, Ms} | Rest], done := Done} = W
          when is_integer(Ms), Ms > 0 ->
            erlang:send_after(Ms, self(), {wake, Id}),
            M2 = M#{Id := W#{steps := Rest, done := Done ++ [sleep],
                             status := sleeping,
                             sleep_deadline_ms =>
                                 erlang:system_time(millisecond) + Ms}},
            save(M2), {keep_state, M2};
        #{steps := [{sleep, BadMs} | _]} = W ->
            M2 = M#{Id := W#{status := failed,
                             error => {invalid_sleep_ms, BadMs}}},
            save(M2), {keep_state, M2};
        #{steps := [{wait_event, _Name, BadMs} | _]} = W
          when not is_integer(BadMs); BadMs < 0 ->
            M2 = M#{Id := W#{status := failed,
                             error => {invalid_wait_timeout_ms, BadMs}}},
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
        #{status := sleeping} = W ->
            M2 = M#{Id := W#{status := running}}, save(M2),
            {keep_state, M2, [{next_event, internal, {advance, Id}}]};
        _ -> {keep_state, M}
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
        #{status := completed} ->
            {keep_state, M, [{reply, From, {error, completed}}]};
        #{status := failed} ->
            {keep_state, M, [{reply, From, {error, failed}}]};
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
        %% Status gates first: while sleeping/waiting the sleep
        %% or wait step is already consumed from steps, so
        %% matching on steps alone would let step_done complete
        %% the NEXT step early.
        #{status := sleeping} ->
            {keep_state, M, [{reply, From, {error, sleeping}}]};
        #{status := waiting} ->
            {keep_state, M, [{reply, From, {error, waiting_for_event}}]};
        #{status := completed} ->
            {keep_state, M, [{reply, From, {error, completed}}]};
        #{status := failed} ->
            {keep_state, M, [{reply, From, {error, failed}}]};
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
            Deadline = case TimeoutMs of
                           none -> none;
                           TMs -> erlang:system_time(millisecond) + TMs
                       end,
            M2 = M#{Id := W#{status := waiting, waiting_for => Name,
                             wait_token => Token,
                             wait_deadline_ms => Deadline}},
            save(M2), {keep_state, M2}
    end.
