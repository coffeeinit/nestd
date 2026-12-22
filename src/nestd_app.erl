-module(nestd_app).
-behaviour(application).
-export([start/2, stop/1, apply_env_config/0]).
start(_Type, _Args) ->
    ok = apply_env_config(),
    nestd_sup:start_link().
stop(_State) -> ok.

%% Config precedence: app env defaults < nestd.yml
%% (NESTD_CONFIG or ./nestd.yml if present) < NESTD_* env vars.
%% Feature flags: features: section / NESTD_FEATURE_<NAME>.
apply_env_config() ->
    Cfg = case os:getenv("NESTD_CONFIG") of
              false ->
                  case filelib:is_regular("nestd.yml") of
                      true -> nestd_config:load("nestd.yml");
                      false -> #{}
                  end;
              Path -> nestd_config:load(Path)
          end,
    set_int(Cfg, "http_port", http_port),
    set_int(Cfg, "ws_port", ws_port),
    set_int(Cfg, "idle_ms", idle_ms),
    set_int(Cfg, "lease_ttl_ms", lease_ttl_ms),
    set_str(Cfg, "store_dir", store_dir),
    set_str(Cfg, "assets_dir", assets_dir),
    set_str(Cfg, "node_id", node_id),
    set_str(Cfg, "docker_socket", docker_socket),
    case maps:get("container_backend", Cfg, none) of
        none -> ok;
        B -> application:set_env(nestd, container_backend,
                                 list_to_atom(B))
    end,
    Features = nestd_features:from_config(Cfg),
    case maps:size(Features) of
        0 -> ok;
        _ -> application:set_env(nestd, features, Features)
    end,
    %% Bucket backend from config file, then env overrides.
    case nestd_config:store_backend_config(Cfg) of
        {ok, {bucket, BucketCfg}} ->
            {ok, _} = nestd_fleet:configure_backend({bucket, BucketCfg});
        _ -> ok
    end,
    env_int("NESTD_HTTP_PORT", http_port),
    env_int("NESTD_WS_PORT", ws_port),
    env_str("NESTD_STORE_DIR", store_dir),
    set_str(Cfg, "operator_secret", operator_secret),
    case os:getenv("NESTD_OPERATOR_SECRET") of
        false -> ok;
        Secret -> application:set_env(nestd, operator_secret,
                                      list_to_binary(Secret))
    end,
    case os:getenv("NESTD_STORE_BACKEND") of
        "bucket" ->
            EnvBucketCfg = #{endpoint => os:getenv("NESTD_BUCKET_ENDPOINT", ""),
                          bucket => os:getenv("NESTD_BUCKET", ""),
                          access => os:getenv("NESTD_BUCKET_ACCESS", ""),
                          secret => os:getenv("NESTD_BUCKET_SECRET", ""),
                          region => os:getenv("NESTD_BUCKET_REGION",
                                               "us-east-1")},
            case nestd_fleet:configure_backend({bucket, EnvBucketCfg}) of
                {ok, _} -> ok;
                {error, Reason} ->
                    io:format("nestd: bucket config rejected: ~p~n", [Reason])
            end;
        _ -> ok
    end,
    ok.

set_int(Cfg, Key, Env) ->
    case maps:get(Key, Cfg, none) of
        none -> ok;
        V -> application:set_env(nestd, Env, list_to_integer(V))
    end.
set_str(Cfg, Key, Env) ->
    case maps:get(Key, Cfg, none) of
        none -> ok;
        V -> application:set_env(nestd, Env, V)
    end.
env_int(Name, Env) ->
    case os:getenv(Name) of
        false -> ok;
        V -> application:set_env(nestd, Env, list_to_integer(V))
    end.
env_str(Name, Env) ->
    case os:getenv(Name) of
        false -> ok;
        V -> application:set_env(nestd, Env, V)
    end.
