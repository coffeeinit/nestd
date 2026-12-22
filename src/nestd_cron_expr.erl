%% 5-field cron expression parser: minute hour day-of-month month
%% day-of-week. Supports *, */n, a, a-b, a-b/n, comma lists, and
%% JAN-DEC / SUN-SAT names. Day matching uses standard cron OR
%% semantics when both dom and dow are restricted.
-module(nestd_cron_expr).
-export([parse/1, matches/2, next_after/2]).

%% parse(Expr) -> {ok, #{minute,hour,dom,month,dow,dom_restricted,
%%                       dow_restricted}} | {error, term()}
%% Field values are sorted integer lists; dow 0..6 (0=Sunday, 7->0).
parse(Expr) when is_binary(Expr) -> parse(binary_to_list(Expr));
parse(Expr) ->
    case string:tokens(Expr, " \t") of
        [Mi, H, Dom, Mo, Dow] ->
            Steps = [{minute, Mi, 0, 59, #{}},
                     {hour, H, 0, 23, #{}},
                     {dom, Dom, 1, 31, #{}},
                     {month, Mo, 1, 12, month_names()},
                     {dow, Dow, 0, 7, dow_names()}],
            case parse_fields(Steps, #{}) of
                {ok, M} ->
                    {ok, M#{dow := lists:usort([D rem 7 || D <- maps:get(dow, M)]),
                            dom_restricted => Dom =/= "*",
                            dow_restricted => Dow =/= "*"}};
                E -> E
            end;
        _ -> {error, {bad_cron_expr, Expr}}
    end.

month_names() ->
    maps:from_list(lists:zip(
        ["JAN","FEB","MAR","APR","MAY","JUN","JUL","AUG","SEP","OCT","NOV","DEC"],
        lists:seq(1, 12))).
dow_names() ->
    maps:from_list(lists:zip(["SUN","MON","TUE","WED","THU","FRI","SAT"],
                             lists:seq(0, 6))).

parse_fields([], Acc) -> {ok, Acc};
parse_fields([{Name, Text, Lo, Hi, Names} | Rest], Acc) ->
    case parse_field(Text, Lo, Hi, Names) of
        {ok, Vals} -> parse_fields(Rest, Acc#{Name => Vals});
        E -> {error, {Name, E}}
    end.

parse_field(Text, Lo, Hi, Names) ->
    Parts = string:split(Text, ",", all),
    Results = [parse_part(P, Lo, Hi, Names) || P <- Parts],
    case [E || {error, _} = E <- Results] of
        [E | _] -> E;
        [] -> {ok, lists:usort(lists:append([V || {ok, V} <- Results]))}
    end.

parse_part(Part, Lo, Hi, Names) ->
    {Range, Step} = case string:split(Part, "/") of
                        [R] -> {R, 1};
                        [R, S] -> {R, parse_int(S)};
                        _ -> {Part, bad}
                    end,
    case Step of
        bad -> {error, {bad_step, Part}};
        _ when Step =< 0 -> {error, {bad_step, Part}};
        _ ->
            case bounds(Range, Lo, Hi, Names) of
                {error, _} = E -> E;
                {A, B} -> {ok, lists:seq(A, B, Step)}
            end
    end.

bounds("*", Lo, Hi, _Names) -> {Lo, Hi};
bounds(Range, Lo, Hi, Names) ->
    Pair = case string:split(Range, "-") of
               [X] -> V = value(X, Names), {V, V};
               [X, Y] -> {value(X, Names), value(Y, Names)};
               _ -> bad
           end,
    case Pair of
        bad -> {error, {bad_range, Range}};
        {bad, _} -> {error, {bad_value, Range}};
        {_, bad} -> {error, {bad_value, Range}};
        {A, B} when A < Lo orelse B > Hi orelse A > B ->
            {error, {out_of_range, Range, Lo, Hi}};
        {A, B} -> {A, B}
    end.

value(Text, Names) ->
    case maps:get(string:uppercase(Text), Names, none) of
        none -> parse_int(Text);
        V -> V
    end.

parse_int(Text) ->
    case string:to_integer(Text) of
        {N, ""} -> N;
        _ -> bad
    end.

%% matches(Expr | Parsed, {{Y,Mo,D},{H,Mi,_S}}) -> boolean()
matches(Expr, DateTime) when is_list(Expr); is_binary(Expr) ->
    case parse(Expr) of
        {ok, Parsed} -> matches(Parsed, DateTime);
        {error, _} -> false
    end;
matches(P, {{Y, Mo, D}, {H, Mi, _S}}) ->
    Dow = calendar:day_of_the_week(Y, Mo, D) rem 7,
    DomOk = lists:member(D, maps:get(dom, P)),
    DowOk = lists:member(Dow, maps:get(dow, P)),
    DayOk = case {maps:get(dom_restricted, P), maps:get(dow_restricted, P)} of
                {true, true} -> DomOk orelse DowOk;
                _ -> DomOk andalso DowOk
            end,
    lists:member(Mi, maps:get(minute, P)) andalso
    lists:member(H, maps:get(hour, P)) andalso
    lists:member(Mo, maps:get(month, P)) andalso DayOk.

%% next_after(Expr | Parsed, DateTime) -> {ok, DateTime} | {error,_}
%% Strictly after DateTime, minute resolution, seconds = 0.
%% Searches up to ~4 years (covers Feb 29).
next_after(Expr, DateTime) when is_list(Expr); is_binary(Expr) ->
    case parse(Expr) of
        {ok, Parsed} -> next_after(Parsed, DateTime);
        E -> E
    end;
next_after(P, DateTime) ->
    Secs = calendar:datetime_to_gregorian_seconds(DateTime),
    Start = (Secs div 60 + 1) * 60,
    search(P, Start, 4 * 366 * 24 * 60).

search(_P, _Secs, 0) -> {error, no_occurrence};
search(P, Secs, Left) ->
    DT = calendar:gregorian_seconds_to_datetime(Secs),
    case matches(P, DT) of
        true -> {ok, DT};
        false -> search(P, Secs + 60, Left - 1)
    end.
