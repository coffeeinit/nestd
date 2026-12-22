-module(nestd_app).
-behaviour(application).
-export([start/2, stop/1, apply_env_config/0]).
start(_Type, _Args) ->
    case apply_env_config() of
        ok -> nestd_sup:start_link();
        {error, _} = E -> E
    end.
stop(_State) -> ok.

%% Config precedence: app env defaults < nestd.yml
%% (NESTD_CONFIG or ./nestd.yml if present) < NESTD_* env vars.
%% Strict: unknown config keys fail boot; every known key is
%% applied (no silently-ignored keys); bad values fail boot.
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
    Steps = [fun() -> nestd_config:validate(Cfg) end,
             fun() -> apply_cfg(Cfg) end,
             fun() -> apply_env_overrides(Cfg) end,
             fun() -> nestd_auth:validate_boot() end],
    first_error(Steps).

first_error([]) -> ok;
first_error([F | Rest]) ->
    case (catch F()) of
        ok -> first_error(Rest);
        {error, _} = E -> E;
        {'EXIT', R} -> {error, {config_failed, R}}
    end.

apply_cfg(Cfg) ->
    Ints = [{"http_port", http_port}, {"ws_port", ws_port},
            {"idle_ms", idle_ms}, {"lease_ttl_ms", lease_ttl_ms},
            {"max_body_bytes", max_body_bytes},
            {"peer_port", peer_port},
            {"cell_history_cap", cell_history_cap},
            {"max_connections", max_connections},
            {"http_rate_per_sec", http_rate_per_sec},
            {"http_max_inflight", http_max_inflight},
            {"sqlite_pool_size", sqlite_pool_size},
            {"control_rotation_grace_ms", control_rotation_grace_ms}],
    Strs = [{"store_dir", store_dir}, {"assets_dir", assets_dir},
            {"node_id", node_id}, {"docker_socket", docker_socket},
            {"podman_socket", podman_socket},
            {"container_image", container_image},
            {"kv_origin", kv_origin}],
    Bins = [{"operator_secret", operator_secret},
            {"data_token", data_token},
            {"secret_store_key", secret_store_key},
            {"peer_secret", peer_secret},
            {"control_secret", control_secret}],
    Bools = [{"queue_sync", queue_sync},
             {"data_auth", data_auth},
             {"control_enabled", control_enabled}],
    Steps = [fun() -> set_ints(Cfg, Ints) end,
             fun() -> set_strs(Cfg, Strs) end,
             fun() -> set_bins(Cfg, Bins) end,
             fun() -> set_bools(Cfg, Bools) end,
             fun() -> set_backend(Cfg, "container_backend",
                                  container_backend,
                                  [{"docker", docker},
                                   {"podman", podman},
                                   {"fake", fake}]) end,
             fun() -> set_backend(Cfg, "cell_state_backend",
                                  cell_state_backend,
                                  [{"term", term}, {"sqlite", sqlite}]) end,
             fun() -> set_rpc_bindings(Cfg) end,
             fun() -> set_features(Cfg) end,
             fun() -> set_store_backend(Cfg) end],
    first_error(Steps).

set_ints(Cfg, Pairs) ->
    first_error([fun() -> set_int(Cfg, K, E) end || {K, E} <- Pairs]).
set_strs(Cfg, Pairs) ->
    first_error([fun() -> set_str(Cfg, K, E) end || {K, E} <- Pairs]).
set_bins(Cfg, Pairs) ->
    first_error([fun() -> set_bin(Cfg, K, E) end || {K, E} <- Pairs]).
set_bools(Cfg, Pairs) ->
    first_error([fun() -> set_bool(Cfg, K, E) end || {K, E} <- Pairs]).

set_int(Cfg, Key, Env) ->
    case maps:get(Key, Cfg, none) of
        none -> ok;
        V -> case (catch list_to_integer(string:trim(V))) of
                 I when is_integer(I) ->
                     application:set_env(nestd, Env, I), ok;
                 _ -> {error, {invalid_config_value, Key, V}}
             end
    end.
set_str(Cfg, Key, Env) ->
    case maps:get(Key, Cfg, none) of
        none -> ok;
        V -> application:set_env(nestd, Env, V), ok
    end.
%% Secrets normalised to binary wherever they came from.
set_bin(Cfg, Key, Env) ->
    case maps:get(Key, Cfg, none) of
        none -> ok;
        V -> application:set_env(nestd, Env, list_to_binary(V)), ok
    end.
set_bool(Cfg, Key, Env) ->
    case maps:get(Key, Cfg, none) of
        none -> ok;
        "true" -> application:set_env(nestd, Env, true), ok;
        "on" -> application:set_env(nestd, Env, true), ok;
        "false" -> application:set_env(nestd, Env, false), ok;
        "off" -> application:set_env(nestd, Env, false), ok;
        V -> {error, {invalid_config_value, Key, V}}
    end.
%% Backend names via allowlist only: never list_to_atom on config.
set_backend(Cfg, Key, Env, Allow) ->
    case maps:get(Key, Cfg, none) of
        none -> ok;
        V -> case lists:keyfind(string:trim(V), 1, Allow) of
                 {_, Atom} -> application:set_env(nestd, Env, Atom), ok;
                 false -> {error, {invalid_config_value, Key, V}}
             end
    end.
%% rpc_bindings: "name:class,name2:class2"
set_rpc_bindings(Cfg) ->
    case maps:get("rpc_bindings", Cfg, none) of
        none -> ok;
        V -> Pairs = [string:split(string:trim(P), ":", all)
                      || P <- string:split(V, ",", all),
                         string:trim(P) =/= ""],
             case [P || P <- Pairs, length(P) =/= 2] of
                 [] -> application:set_env(
                         nestd, rpc_bindings,
                         maps:from_list([{K, C} || [K, C] <- Pairs])), ok;
                 _ -> {error, {invalid_config_value, "rpc_bindings", V}}
             end
    end.
set_features(Cfg) ->
    Features = nestd_features:from_config(Cfg),
    case maps:size(Features) of
        0 -> ok;
        _ -> application:set_env(nestd, features, Features), ok
    end.
%% Bucket config present but incomplete/invalid = fail boot,
%% never silently fall back to local store.
set_store_backend(Cfg) ->
    case nestd_config:store_backend_config(Cfg) of
        {ok, {bucket, BucketCfg}} ->
            case nestd_fleet:configure_backend({bucket, BucketCfg}) of
                {ok, _} -> ok;
                {error, _} = E -> E
            end;
        {ok, local} -> ok;
        {error, _} = E -> E
    end.

apply_env_overrides(_Cfg) ->
    Steps = [fun() -> env_int("NESTD_HTTP_PORT", http_port) end,
             fun() -> env_int("NESTD_WS_PORT", ws_port) end,
             fun() -> env_str("NESTD_STORE_DIR", store_dir) end,
             fun() -> env_bin("NESTD_OPERATOR_SECRET", operator_secret) end,
             fun() -> env_bin("NESTD_DATA_TOKEN", data_token) end,
             fun() -> env_bin("NESTD_SECRET_KEY", secret_store_key) end,
             fun() -> env_store_backend() end],
    first_error(Steps).

env_store_backend() ->
    case os:getenv("NESTD_STORE_BACKEND") of
        false -> ok;
        "local" -> ok;
        "bucket" ->
            EnvBucketCfg = #{endpoint => os:getenv("NESTD_BUCKET_ENDPOINT", ""),
                             bucket => os:getenv("NESTD_BUCKET", ""),
                             access => os:getenv("NESTD_BUCKET_ACCESS", ""),
                             secret => os:getenv("NESTD_BUCKET_SECRET", ""),
                             region => os:getenv("NESTD_BUCKET_REGION",
                                                  "us-east-1")},
            case nestd_fleet:configure_backend({bucket, EnvBucketCfg}) of
                {ok, _} -> ok;
                {error, _} = E -> E
            end;
        Other -> {error, {invalid_store_backend, Other}}
    end.

env_int(Name, Env) ->
    case os:getenv(Name) of
        false -> ok;
        V -> case (catch list_to_integer(string:trim(V))) of
                 I when is_integer(I) ->
                     application:set_env(nestd, Env, I), ok;
                 _ -> {error, {invalid_env_value, Name, V}}
             end
    end.
env_str(Name, Env) ->
    case os:getenv(Name) of
        false -> ok;
        V -> application:set_env(nestd, Env, V), ok
    end.
env_bin(Name, Env) ->
    case os:getenv(Name) of
        false -> ok;
        V -> application:set_env(nestd, Env, list_to_binary(V)), ok
    end.
