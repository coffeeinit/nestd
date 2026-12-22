%% Tracing spans: span ids, parent linkage, bounded ETS export.
-module(nestd_trace).
-behaviour(gen_server).
-export([start_link/0, start_span/1, start_span/2, finish_span/1,
         finish_span/2, span/2, span/3, export/0, clear/0, new_id/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).
-define(TAB, nestd_trace_tab).
-define(MAX, 4096).
start_link() ->
    case nestd_features:check(tracing) of
        ok -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []);
        {error,_}=E -> E
    end.
new_id() ->
    <<Id:64>> = crypto:strong_rand_bytes(8),
    list_to_binary(io_lib:format("~16.16.0b", [Id])).
start_span(Name) -> start_span(Name, none).
start_span(Name, Parent) ->
    case nestd_features:check(tracing) of
        {error,_}=E -> E;
        ok ->
            Span = #{span_id => new_id(), parent_id => Parent,
                     name => to_bin(Name),
                     start_ms => erlang:system_time(millisecond),
                     start_mono => erlang:monotonic_time(microsecond)},
            {ok, Span}
    end.
finish_span(Span) -> finish_span(Span, #{}).
finish_span(Span, Attrs) ->
    case nestd_features:check(tracing) of
        {error,_}=E -> E;
        ok ->
            Done = Span#{attrs => Attrs,
                         duration_us => erlang:monotonic_time(microsecond) -
                                        maps:get(start_mono, Span),
                         end_ms => erlang:system_time(millisecond)},
            gen_server:call(?MODULE, {record, Done}),
            {ok, Done}
    end.
span(Name, Fun) -> span(Name, none, Fun).
span(Name, Parent, Fun) ->
    case start_span(Name, Parent) of
        {error,_}=E -> E;
        {ok, Span} ->
            try Fun(Span) of
                Res -> finish_span(Span, #{status => ok}), Res
            catch C:R:St ->
                finish_span(Span, #{status => error}),
                erlang:raise(C, R, St)
            end
    end.
export() ->
    case nestd_features:check(tracing) of
        {error,_}=E -> E;
        ok ->
            Rows = catch ets:tab2list(?TAB),
            case Rows of
                {'EXIT',_} -> {ok, []};
                _ -> {ok, [maps:without([start_mono], S)
                            || {_Id, S} <- lists:sort(Rows)]}
            end
    end.
clear() ->
    case nestd_features:check(tracing) of
        ok -> gen_server:call(?MODULE, clear);
        {error,_}=E -> E
    end.
to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> list_to_binary(L);
to_bin(A) when is_atom(A) -> atom_to_binary(A, utf8).
init([]) -> ets:new(?TAB, [named_table, public, ordered_set]), {ok, #{n => 0}}.
handle_call({record, Span}, _From, S) ->
    N = maps:get(n, S),
    case N >= ?MAX of
        true -> ets:delete(?TAB, ets:first(?TAB));
        false -> ok
    end,
    ets:insert(?TAB, {maps:get(span_id, Span), Span}),
    {reply, ok, S#{n := min(N + 1, ?MAX)}};
handle_call(clear, _From, S) ->
    ets:delete_all_objects(?TAB), {reply, ok, S#{n := 0}};
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.
