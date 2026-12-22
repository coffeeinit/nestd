%% Env/secrets: ${ENV} expansion; redact/1 for display. OS env only.
-module(nestd_env).
-export([expand/1, get_secret/1, redact/1]).

%% Expand ${NAME} from the OS env, recursively (a value may
%% reference another var). Cycle-safe: a name already being
%% expanded on this path expands to "" instead of looping
%% forever (A=${A} or A=${B}, B=${A}); depth is also capped.
%% Unset vars expand to "" (unchanged behaviour).
expand(S) when is_list(S) -> expand(S, [], 0);
expand(B) when is_binary(B) -> expand(binary_to_list(B)).

expand(S, _Seen, Depth) when Depth > 32 -> S;
expand(S, Seen, Depth) ->
    case re:run(S, "\\$\\{([A-Z0-9_]+)\\}",
                [{capture, all_but_first, list}]) of
        {match, [Name]} ->
            Value = case lists:member(Name, Seen) of
                        true -> "";
                        false -> expand(os:getenv(Name, ""),
                                        [Name | Seen], Depth + 1)
                    end,
            expand(lists:flatten(
                     string:replace(S, "${" ++ Name ++ "}", Value, all)),
                   Seen, Depth);
        nomatch -> S
    end.

get_secret(Name) ->
    case os:getenv(Name) of false -> {error, not_set}; V -> {ok, V} end.

redact(B) when is_binary(B) -> redact(binary_to_list(B));
redact(S) when is_list(S), length(S) > 4 ->
    lists:sublist(S, 2) ++ "***" ++ lists:nthtail(length(S) - 2, S);
redact(_) -> "***".
