%% Interval cron: fires message to a cell. Single-runner flag guards
%% overlapping ticks on this node; fleet single-runner uses bucket lease.
-module(nestd_cron).
-behaviour(gen_server).
-export([start_link/0, add/5, add_expr/5, remove/1, list/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
add(_Id, IntervalMs, _Class, _NestId, _Msg)
  when not is_integer(IntervalMs); IntervalMs =< 0 ->
    {error, {invalid_interval_ms, IntervalMs}};
add(Id, IntervalMs, Class, NestId, Msg) ->
    gen_server:call(?MODULE, {add, Id, IntervalMs, Class, NestId, Msg}).
%% add_expr(Id, "*/5 * * * *", Class, NestId, Msg): 5-field cron
%% expression, fires at most once per matching minute.
add_expr(Id, Expr, Class, NestId, Msg) ->
    case nestd_cron_expr:parse(Expr) of
        {ok, Parsed} ->
            gen_server:call(?MODULE, {add_expr, Id, Parsed, Class, NestId, Msg});
        E -> E
    end.
remove(Id) -> gen_server:call(?MODULE, {remove, Id}).
list() -> gen_server:call(?MODULE, list).

init([]) ->
    erlang:send_after(100, self(), tick),
    {ok, #{entries => #{}, running => false}}.

handle_call({add, Id, Ms, C, I, Msg}, _From, S = #{entries := E}) ->
    Entry = #{interval => Ms, class => C, cell => I, msg => Msg,
              last => erlang:monotonic_time(millisecond)},
    {reply, ok, S#{entries := E#{Id => Entry}}};
handle_call({add_expr, Id, Parsed, C, I, Msg}, _From, S = #{entries := E}) ->
    Entry = #{expr => Parsed, class => C, cell => I, msg => Msg,
              last_fired => none},
    {reply, ok, S#{entries := E#{Id => Entry}}};
handle_call({remove, Id}, _From, S = #{entries := E}) ->
    {reply, ok, S#{entries := maps:remove(Id, E)}};
handle_call(list, _From, S) -> {reply, maps:keys(maps:get(entries, S)), S}.

handle_cast(_, S) -> {noreply, S}.
handle_info(tick, S = #{entries := E, running := false}) ->
    Now = erlang:monotonic_time(millisecond),
    E2 = maps:map(fun(_Id, En) -> tick_entry(En, Now) end, E),
    erlang:send_after(100, self(), tick),
    {noreply, S#{entries := E2}};
handle_info(_, S) -> {noreply, S}.

tick_entry(En = #{interval := Ms, last := Last}, Now) ->
    case Now - Last >= Ms of
        true ->
            catch nestd_router:send(maps:get(class, En),
                                      maps:get(cell, En), maps:get(msg, En)),
            En#{last := Now};
        false -> En
    end;
tick_entry(En = #{expr := Parsed, last_fired := LastFired}, _Now) ->
    {{Y, Mo, D}, {H, Mi, _S}} = calendar:local_time(),
    Minute = {Y, Mo, D, H, Mi},
    case LastFired =/= Minute andalso
         nestd_cron_expr:matches(Parsed, {{Y, Mo, D}, {H, Mi, 0}}) of
        true ->
            catch nestd_router:send(maps:get(class, En),
                                      maps:get(cell, En), maps:get(msg, En)),
            En#{last_fired := Minute};
        false -> En
    end;
tick_entry(En, _Now) -> En.
