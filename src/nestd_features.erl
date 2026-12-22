%% Feature flags: nestd.yml `features:` section (or flat
%% `features.<name>: on|off`), app env `features` map, or env
%% NESTD_FEATURE_<NAME>=on|off (highest precedence). Default on.
%% Disabled feature = typed {error, {feature_disabled, Name}} from
%% its API and its process is not started by nestd_sup.
-module(nestd_features).
-export([known/0, enabled/1, check/1, all/0, set/2, from_config/1]).

known() -> [pg, dist, supervision, hot_upgrade, cache, telemetry,
            backpressure, breaker, ratelimit, tracing, container].

enabled(Name) ->
    case os:getenv("NESTD_FEATURE_" ++
                   string:uppercase(atom_to_list(Name))) of
        false ->
            Env = application:get_env(nestd, features, #{}),
            case Env of
                M when is_map(M) -> truthy(maps:get(Name, M, true));
                L when is_list(L) -> truthy(proplists:get_value(Name, L, true));
                _ -> true
            end;
        V -> truthy(V)
    end.

check(Name) ->
    case enabled(Name) of
        true -> ok;
        false -> {error, {feature_disabled, Name}}
    end.

all() -> maps:from_list([{F, enabled(F)} || F <- known()]).

%% Test/operator toggle at runtime (app env; env var still wins).
set(Name, On) ->
    Env = application:get_env(nestd, features, #{}),
    M = case Env of X when is_map(X) -> X; _ -> #{} end,
    application:set_env(nestd, features, M#{Name => truthy(On)}),
    ok.

%% Config map (nestd_config:load/1) -> features map for app env.
%% Accepts "features.pg" => "off" entries; unknown names ignored
%% here (strict config validation rejects them earlier).
from_config(Cfg) when is_map(Cfg) ->
    maps:from_list(
      [{F, truthy(maps:get("features." ++ atom_to_list(F), Cfg, "on"))}
       || F <- known(),
          maps:is_key("features." ++ atom_to_list(F), Cfg)]).

truthy(true) -> true;
truthy(false) -> false;
truthy(V) when is_list(V) ->
    lists:member(string:lowercase(string:trim(V)),
                 ["on", "true", "yes", "1", "enabled"]);
truthy(V) when is_binary(V) -> truthy(binary_to_list(V));
truthy(_) -> true.
