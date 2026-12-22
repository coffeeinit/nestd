%% Stateless worker pool: fixed set of worker processes running a
%% handler fun. No state survives a request (handler is pure
%% request -> reply). Dispatch is least-loaded by default
%% (round-robin tie-break) or strict round-robin. A handler crash
%% kills only its worker: the caller gets a typed error, the pool
%% spawns a replacement, other workers/requests are unaffected.
-module(nestd_worker).
-behaviour(gen_server).
-export([start_pool/3, start_pool/4, stop_pool/1, dispatch/2,
         dispatch/3, status/1, workers/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

%% start_pool(Name, Size, HandlerFun) ; Opts: #{strategy =>
%% least_loaded | round_robin}. HandlerFun: fun(Req) -> Reply.
start_pool(Name, Size, Handler) -> start_pool(Name, Size, Handler, #{}).
start_pool(Name, Size, Handler, Opts)
  when is_atom(Name), is_integer(Size), Size >= 1, is_function(Handler, 1) ->
    gen_server:start_link({local, Name}, ?MODULE,
                          {Size, Handler, Opts}, []);
start_pool(_, _, _, _) -> {error, invalid_pool_config}.

stop_pool(Name) ->
    case whereis(Name) of
        undefined -> {error, not_started};
        _ -> gen_server:stop(Name)
    end.

dispatch(Name, Req) -> dispatch(Name, Req, 30000).
dispatch(Name, Req, Timeout) ->
    case whereis(Name) of
        undefined -> {error, {pool_not_started, Name}};
        _ ->
            {ok, Worker} = gen_server:call(Name, checkout),
            %% Proxy process owns the worker reply: on timeout the
            %% caller returns at once, the late reply lands in the
            %% proxy (never the caller's mailbox), and the pool
            %% load is only released when the worker really
            %% finishes or dies.
            Caller = self(),
            Ref = make_ref(),
            spawn(fun() -> dispatch_proxy(Caller, Ref, Name, Worker,
                                          Req, Timeout) end),
            receive {Ref, Result} -> Result end
    end.

dispatch_proxy(Caller, Ref, Name, Worker, Req, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    dispatch_attempt(Caller, Ref, Name, Worker, Req, Deadline, 3).

%% A request still queued behind a crashing handler never ran:
%% the worker acks {started, Ref} before invoking the handler,
%% so a DOWN before that ack is safe to retry on another worker.
%% A DOWN after the ack is a real handler crash: typed error.
dispatch_attempt(Caller, Ref, Name, Worker, Req, Deadline, Retries) ->
    Mon = erlang:monitor(process, Worker),
    Worker ! {work, self(), Ref, Req},
    Remaining = max(0, Deadline - erlang:monotonic_time(millisecond)),
    receive
        {started, Ref} ->
            dispatch_started(Caller, Ref, Name, Worker, Mon, Deadline);
        {Ref, Reply} ->
            erlang:demonitor(Mon, [flush]),
            gen_server:cast(Name, {done, Worker}),
            Caller ! {Ref, {ok, Reply}};
        {'DOWN', Mon, process, Worker, Reason} ->
            gen_server:cast(Name, {done, Worker}),
            case Retries > 0 andalso
                 erlang:monotonic_time(millisecond) < Deadline of
                true ->
                    case catch gen_server:call(Name, checkout) of
                        {ok, Next} ->
                            dispatch_attempt(Caller, Ref, Name, Next,
                                             Req, Deadline,
                                             Retries - 1);
                        _ -> Caller ! {Ref, {error,
                                              {worker_crashed, Reason}}}
                    end;
                false ->
                    Caller ! {Ref, {error, {worker_crashed, Reason}}}
            end
    after Remaining ->
        Caller ! {Ref, {error, dispatch_timeout}},
        dispatch_swallow(Name, Worker, Mon, Ref)
    end.

dispatch_started(Caller, Ref, Name, Worker, Mon, Deadline) ->
    Remaining = max(0, Deadline - erlang:monotonic_time(millisecond)),
    receive
        {Ref, Reply} ->
            erlang:demonitor(Mon, [flush]),
            gen_server:cast(Name, {done, Worker}),
            Caller ! {Ref, {ok, Reply}};
        {'DOWN', Mon, process, Worker, Reason} ->
            gen_server:cast(Name, {done, Worker}),
            Caller ! {Ref, {error, {worker_crashed, Reason}}}
    after Remaining ->
        Caller ! {Ref, {error, dispatch_timeout}},
        dispatch_swallow(Name, Worker, Mon, Ref)
    end.

%% After a timeout the proxy stays to absorb the late reply /
%% started-ack and only then releases the pool load.
dispatch_swallow(Name, Worker, Mon, Ref) ->
    receive
        {started, Ref} -> dispatch_swallow(Name, Worker, Mon, Ref);
        {Ref, _LateReply} ->
            erlang:demonitor(Mon, [flush]),
            gen_server:cast(Name, {done, Worker});
        {'DOWN', Mon, process, Worker, _Reason} ->
            gen_server:cast(Name, {done, Worker})
    end.

status(Name) ->
    case whereis(Name) of
        undefined -> {error, not_started};
        _ -> gen_server:call(Name, status)
    end.
workers(Name) ->
    case status(Name) of
        {ok, #{workers := Ws}} -> {ok, [P || {P, _Load} <- Ws]};
        E -> E
    end.

init({Size, Handler, Opts}) ->
    Workers = [spawn_worker(Handler) || _ <- lists:seq(1, Size)],
    {ok, #{handler => Handler, size => Size,
           strategy => maps:get(strategy, Opts, least_loaded),
           workers => [{P, 0} || P <- Workers], next => 0,
           dispatched => 0, crashed => 0}}.

spawn_worker(Handler) ->
    Pid = spawn(fun() -> worker_loop(Handler) end),
    erlang:monitor(process, Pid),
    Pid.

%% No try/catch: a handler crash must kill the worker so the pool
%% restarts a clean one (crash isolation), never serve from a
%% possibly-corrupted process.
worker_loop(Handler) ->
    receive
        {work, From, Ref, Req} ->
            From ! {started, Ref},
            Reply = Handler(Req),
            From ! {Ref, Reply},
            worker_loop(Handler)
    end.

handle_call(checkout, _From, S0) ->
    %% Replace dead workers synchronously: a checkout racing a
    %% crash must never hand out a dead pid (queued good work
    %% would burn its retries on dead incarnations).
    Handler = maps:get(handler, S0),
    {Workers0, Dead} = lists:foldl(
        fun({P, L}, {Acc, D}) ->
            case is_process_alive(P) of
                true -> {Acc ++ [{P, L}], D};
                false -> {Acc ++ [{spawn_worker(Handler), 0}], D + 1}
            end
        end, {[], 0}, maps:get(workers, S0)),
    S = S0#{workers := Workers0,
            crashed := maps:get(crashed, S0) + Dead},
    {Pid, S2} = pick(S),
    Workers = [{P, case P of Pid -> L + 1; _ -> L end}
               || {P, L} <- maps:get(workers, S2)],
    {reply, {ok, Pid},
     S2#{workers := Workers,
         dispatched := maps:get(dispatched, S2) + 1}};
handle_call(status, _From, S) ->
    {reply, {ok, maps:with([size, strategy, workers, dispatched,
                            crashed], S)}, S};
handle_call(_, _From, S) -> {reply, {error, unknown_call}, S}.

handle_cast({done, Pid}, S) ->
    Workers = [{P, case P of Pid -> max(0, L - 1); _ -> L end}
               || {P, L} <- maps:get(workers, S)],
    {noreply, S#{workers := Workers}};
handle_cast(_, S) -> {noreply, S}.

handle_info({'DOWN', _Ref, process, Pid, _Reason}, S) ->
    Workers = maps:get(workers, S),
    case lists:keymember(Pid, 1, Workers) of
        false -> {noreply, S};
        true ->
            New = spawn_worker(maps:get(handler, S)),
            Workers2 = [{case P of Pid -> New; _ -> P end,
                         case P of Pid -> 0; _ -> L end}
                        || {P, L} <- Workers],
            {noreply, S#{workers := Workers2,
                         crashed := maps:get(crashed, S) + 1}}
    end;
handle_info(_, S) -> {noreply, S}.

pick(S = #{workers := Workers, next := Next, strategy := Strat}) ->
    N = length(Workers),
    Idx = case Strat of
              round_robin -> Next rem N;
              least_loaded ->
                  Min = lists:min([L || {_, L} <- Workers]),
                  %% Among least-loaded, rotate from Next so
                  %% sequential dispatches still spread evenly.
                  Order = [(Next + I) rem N || I <- lists:seq(0, N - 1)],
                  hd([I || I <- Order,
                           element(2, lists:nth(I + 1, Workers)) =:= Min])
          end,
    {Pid, _} = lists:nth(Idx + 1, Workers),
    {Pid, S#{next := Idx + 1}}.
