%% Telemetry: ETS counters + histogram buckets, bounded shed
%% queue (events dropped + counted past 8192 mailbox depth).
-module(nestd_telemetry).
-behaviour(gen_server).
-export([start_link/0, inc/1, inc/2, observe/2, event/1, snapshot/0, observer_info/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(TAB, nestd_telemetry_tab).
-define(MAX_QUEUE, 8192).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
inc(Name) -> inc(Name, 1).
inc(Name, N) ->
    catch ets:update_counter(?TAB, {counter, Name}, N, {{counter, Name}, 0}), ok.
observe(Name, ValueMs) ->
    Bucket = bucket(ValueMs),
    catch ets:update_counter(?TAB, {hist, Name, Bucket}, 1,
                             {{hist, Name, Bucket}, 0}),
    inc({Name, count}), ok.
event(Name) ->
    case process_info(whereis(?MODULE), message_queue_len) of
        {message_queue_len, Len} when Len > ?MAX_QUEUE ->
            inc(telemetry_shed), {error, shed};
        _ -> gen_server:cast(?MODULE, {event, Name}), ok
    end.
snapshot() ->
    Rows = catch ets:tab2list(?TAB),
    case Rows of
        {'EXIT', _} -> #{};
        _ -> maps:from_list([{key_str(K), V} || {K, V} <- Rows])
    end.

%% Observer-style runtime info for /metrics (no observer GUI needed).
observer_info() ->
    Mem = erlang:memory(),
    #{otp_release => list_to_binary(erlang:system_info(otp_release)),
      process_count => erlang:system_info(process_count),
      schedulers => erlang:system_info(schedulers_online),
      run_queue => erlang:statistics(run_queue),
      memory_total => proplists:get_value(total, Mem, 0),
      memory_processes => proplists:get_value(processes, Mem, 0),
      memory_ets => proplists:get_value(ets, Mem, 0),
      uptime_ms => element(1, erlang:statistics(wall_clock)),
      node => atom_to_binary(node(), utf8),
      features => nestd_features:all()}.

bucket(V) when V =< 1 -> <<"le_1ms">>;
bucket(V) when V =< 10 -> <<"le_10ms">>;
bucket(V) when V =< 100 -> <<"le_100ms">>;
bucket(V) when V =< 1000 -> <<"le_1000ms">>;
bucket(_) -> <<"gt_1000ms">>.

key_str({counter, Name}) when is_atom(Name) -> atom_to_binary(Name, utf8);
key_str({counter, {Name, count}}) ->
    <<(atom_to_binary(Name, utf8))/binary, "_count">>;
key_str({hist, Name, Bucket}) ->
    <<(atom_to_binary(Name, utf8))/binary, "_", Bucket/binary>>;
key_str({http_route, Route, Code}) ->
    <<"http_route_", Route/binary, "_",
      (integer_to_binary(Code))/binary>>;
key_str({Name, count}) when is_atom(Name) ->
    <<(atom_to_binary(Name, utf8))/binary, "_count">>;
key_str(Other) ->
    iolist_to_binary(io_lib:format("~p", [Other])).

init([]) ->
    ets:new(?TAB, [named_table, public, set]),
    {ok, #{}}.
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast({event, Name}, S) -> inc(Name), {noreply, S};
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.
