%% Env/secrets: ${ENV} expansion; redact/1 for display. OS env only.
-module(nestd_env).
-export([expand/1, get_secret/1, redact/1]).
expand(S) ->
    case re:run(S, "\\$\\{([A-Z0-9_]+)\\}", [{capture, all_but_first, list}]) of
        {match, [Name]} ->
            expand(lists:flatten(string:replace(S, "${" ++ Name ++ "}",
                                                 os:getenv(Name, ""), all)));
        nomatch -> S
    end.
get_secret(Name) ->
    case os:getenv(Name) of false -> {error, not_set}; V -> {ok, V} end.
redact(S) when length(S) > 4 ->
    lists:sublist(S, 2) ++ "***" ++ lists:nthtail(length(S) - 2, S);
redact(_) -> "***".
