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
            Ref = make_ref(),
            Mon = erlang:monitor(process, Worker),
            Worker ! {work, self(), Ref, Req},
            receive
                {Ref, Reply} ->
                    erlang:demonitor(Mon, [flush]),
                    gen_server:cast(Name, {done, Worker}),
                    {ok, Reply};
                {'DOWN', Mon, process, Worker, Reason} ->
                    gen_server:cast(Name, {done, Worker}),
                    {error, {worker_crashed, Reason}}
            after Timeout ->
                erlang:demonitor(Mon, [flush]),
                gen_server:cast(Name, {done, Worker}),
                {error, dispatch_timeout}
            end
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
            Reply = Handler(Req),
            From ! {Ref, Reply},
            worker_loop(Handler)
    end.

handle_call(checkout, _From, S) ->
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
