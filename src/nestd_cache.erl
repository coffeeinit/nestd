%% ETS (hot) + dets (durable) cache with TTL. ETS is the read
%% path; dets mirrors writes so a restart keeps warm entries.
-module(nestd_cache).
-behaviour(gen_server).
-export([start_link/0, start_link/1, put/2, put/3, get/1, delete/1,
         clear/0, stats/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).
-define(TAB, nestd_cache_tab).
-define(DETS, nestd_cache_dets).
start_link() -> start_link(#{}).
start_link(Opts) ->
    case nestd_features:check(cache) of
        ok -> gen_server:start_link({local, ?MODULE}, ?MODULE, Opts, []);
        {error,_}=E -> E
    end.
put(K, V) -> put(K, V, 60000).
put(K, V, TtlMs) ->
    case nestd_features:check(cache) of
        ok -> gen_server:call(?MODULE, {put, K, V, TtlMs});
        {error,_}=E -> E
    end.
get(K) ->
    case nestd_features:check(cache) of
        {error,_}=E -> E;
        ok ->
            Now = erlang:monotonic_time(millisecond),
            case catch ets:lookup(?TAB, K) of
                [{K, V, Exp}] when Exp > Now -> {ok, V};
                [{K, _, _}] -> delete(K), not_found;
                _ -> not_found
            end
    end.
delete(K) ->
    case nestd_features:check(cache) of
        ok -> gen_server:call(?MODULE, {delete, K});
        {error,_}=E -> E
    end.
clear() ->
    case nestd_features:check(cache) of
        ok -> gen_server:call(?MODULE, clear);
        {error,_}=E -> E
    end.
stats() ->
    case nestd_features:check(cache) of
        ok -> {ok, #{ets_size => (catch ets:info(?TAB, size)),
                     dets_size => (catch dets:info(?DETS, size))}};
        {error,_}=E -> E
    end.
init(Opts) ->
    ets:new(?TAB, [named_table, public, set]),
    Dir = maps:get(dir, Opts, application:get_env(nestd, store_dir, "data")),
    ok = filelib:ensure_dir(filename:join(Dir, "keep")),
    File = filename:join(Dir, "nestd-cache.dets"),
    {ok, ?DETS} = dets:open_file(?DETS, [{file, File}, {type, set}]),
    Now = erlang:monotonic_time(millisecond),
    Wall = erlang:system_time(millisecond),
    dets:traverse(?DETS, fun({K, V, ExpWall}) ->
        case ExpWall > Wall of
            true -> ets:insert(?TAB, {K, V, Now + (ExpWall - Wall)}), continue;
            false -> continue
        end end),
    {ok, #{}}.
handle_call({put, K, V, TtlMs}, _From, S) ->
    Exp = erlang:monotonic_time(millisecond) + TtlMs,
    ets:insert(?TAB, {K, V, Exp}),
    dets:insert(?DETS, {K, V, erlang:system_time(millisecond) + TtlMs}),
    {reply, ok, S};
handle_call({delete, K}, _From, S) ->
    ets:delete(?TAB, K), dets:delete(?DETS, K), {reply, ok, S};
handle_call(clear, _From, S) ->
    ets:delete_all_objects(?TAB), dets:delete_all_objects(?DETS),
    {reply, ok, S};
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.
terminate(_, _) -> catch dets:close(?DETS), ok.
