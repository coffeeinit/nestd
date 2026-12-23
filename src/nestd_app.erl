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
    case load_config() of
        {error, _} = E -> E;
        {ok, Cfg} ->
            %% Transactional: a failed apply restores the exact
            %% pre-apply app env, so a retry (or a caller that
            %% catches the boot error) never runs on a half-
            %% applied mix of old and new config (SEP-C).
            Snapshot = application:get_all_env(nestd),
            Steps = [fun() -> apply_cfg(Cfg) end,
                     fun() -> apply_env_overrides(Cfg) end,
                     fun() -> validate_env_matrix() end,
                     fun() -> validate_port_conflicts() end,
                     fun() -> nestd_auth:validate_boot() end,
                     fun() -> nestd_tls:validate_config() end],
            case first_error(Steps) of
                ok -> ok;
                {error, _} = E ->
                    restore_app_env(Snapshot),
                    E
            end
    end.
restore_app_env(Snapshot) ->
    Current = [K || {K, _V} <- application:get_all_env(nestd)],
    [application:unset_env(nestd, K)
     || K <- Current, not lists:keymember(K, 1, Snapshot)],
    [application:set_env(nestd, K, V, [{persistent, true}])
     || {K, V} <- Snapshot],
    ok.

%% Strict load: missing/malformed/duplicate/unknown config is a
%% typed boot error, never a crash or a silent default.
load_config() ->
    case os:getenv("NESTD_CONFIG") of
        false ->
            case filelib:is_regular("nestd.yml") of
                true -> nestd_config:load_strict("nestd.yml");
                false -> {ok, #{}}
            end;
        Path -> nestd_config:load_strict(Path)
    end.

%% Env vars whose values are enums/booleans elsewhere must not
%% silently mean something else ("banana" disabling a feature,
%% "OFF" leaving auth on, a typo'd bind falling back to
%% loopback). Validate the whole matrix at boot.
validate_env_matrix() ->
    FeatureSteps =
        [fun() -> env_bool_word(
                    "NESTD_FEATURE_" ++
                    string:uppercase(atom_to_list(F))) end
         || F <- nestd_features:known()],
    Steps = [fun() -> env_on_off("NESTD_OPERATOR_AUTH") end,
             fun() -> env_on_off("NESTD_DATA_AUTH") end,
             fun() -> env_one_zero("NESTD_ALLOW_FAKE") end,
             fun() -> env_one_zero(
                        "NESTD_CONTAINER_OPERATOR_OPTS") end,
             fun() -> env_bind() end] ++ FeatureSteps,
    first_error(Steps).

env_on_off(Name) ->
    case os:getenv(Name) of
        false -> ok;
        "on" -> ok;
        "off" -> ok;
        V -> {error, {invalid_env_value, Name, V}}
    end.

%% Test/operator gates are exactly "1" (on) or "0"/unset
%% (off); anything else is a typo that must fail boot rather
%% than silently mean off.
env_one_zero(Name) ->
    case os:getenv(Name) of
        false -> ok;
        "1" -> ok;
        "0" -> ok;
        V -> {error, {invalid_env_value, Name, V}}
    end.

env_bool_word(Name) ->
    case os:getenv(Name) of
        false -> ok;
        V -> case bool_word(V) of
                 {ok, _} -> ok;
                 error -> {error, {invalid_env_value, Name, V}}
             end
    end.

bool_word(V) ->
    case string:lowercase(string:trim(V)) of
        W when W =:= "on"; W =:= "true"; W =:= "yes"; W =:= "1";
               W =:= "enabled" -> {ok, true};
        W when W =:= "off"; W =:= "false"; W =:= "no"; W =:= "0";
               W =:= "disabled" -> {ok, false};
        _ -> error
    end.

env_bind() ->
    case os:getenv("NESTD_BIND") of
        false -> ok;
        "0.0.0.0" -> ok;
        V -> case inet:parse_address(V) of
                 {ok, _} -> ok;
                 _ -> {error, {invalid_env_value, "NESTD_BIND", V}}
             end
    end.

%% http/ws/tls listeners must not be configured onto one port
%% (second listen would crash the supervisor at boot).
validate_port_conflicts() ->
    Ports = [{http_port, application:get_env(nestd, http_port, 8787)},
             {ws_port, application:get_env(nestd, ws_port, 8788)},
             {tls_port, application:get_env(nestd, tls_port, 0)}],
    Active = [{K, P} || {K, P} <- Ports, is_integer(P), P > 0],
    Conflicts = [{A, B, P} || {A, P} <- Active, {B, P2} <- Active,
                              A < B, P =:= P2],
    case Conflicts of
        [] -> ok;
        [{A, B, P} | _] -> {error, {port_conflict, A, B, P}}
    end.

%% Allowed ranges for integer config keys. Ports are real
%% ports; limits must be positive; a typo'd huge/negative
%% value fails boot instead of wedging a subsystem later.
int_range("http_port") -> {1, 65535};
int_range("ws_port") -> {1, 65535};
int_range("tls_port") -> {0, 65535};
int_range("peer_port") -> {0, 65535};
int_range("idle_ms") -> {0, 604800000};
int_range("lease_ttl_ms") -> {1, 86400000};
int_range("max_body_bytes") -> {1, 1073741824};
int_range("cell_history_cap") -> {0, 10000000};
int_range("cell_history_max_bytes") -> {1, 1073741824};
int_range("cell_delta_compact_after") -> {0, 1000000};
int_range("max_resident_cells") -> {1, 10000000};
int_range("guest_max_output_bytes") -> {1, 1073741824};
int_range("sqlite_max_output_bytes") -> {1, 1073741824};
int_range("max_connections") -> {1, 1000000};
int_range("http_rate_per_sec") -> {1, 10000000};
int_range("http_max_inflight") -> {1, 1000000};
int_range("max_inflight_body_bytes") -> {1, 68719476736};
int_range("sqlite_pool_size") -> {1, 1024};
int_range("control_rotation_grace_ms") -> {0, 86400000};
int_range(_) -> {-1000000000, 1000000000}.

first_error([]) -> ok;
first_error([F | Rest]) ->
    case (catch F()) of
        ok -> first_error(Rest);
        {error, _} = E -> E;
        {'EXIT', R} -> {error, {config_failed, R}}
    end.

apply_cfg(Cfg) ->
    Ints = [{"http_port", http_port}, {"ws_port", ws_port},
            {"tls_port", tls_port},
            {"idle_ms", idle_ms}, {"lease_ttl_ms", lease_ttl_ms},
            {"max_body_bytes", max_body_bytes},
            {"peer_port", peer_port},
            {"cell_history_cap", cell_history_cap},
            {"cell_history_max_bytes", cell_history_max_bytes},
            {"cell_delta_compact_after", cell_delta_compact_after},
            {"max_resident_cells", max_resident_cells},
            {"guest_max_output_bytes", guest_max_output_bytes},
            {"sqlite_max_output_bytes", sqlite_max_output_bytes},
            {"max_connections", max_connections},
            {"http_rate_per_sec", http_rate_per_sec},
            {"http_max_inflight", http_max_inflight},
            {"max_inflight_body_bytes", max_inflight_body_bytes},
            {"sqlite_pool_size", sqlite_pool_size},
            {"control_rotation_grace_ms", control_rotation_grace_ms}],
    Strs = [{"store_dir", store_dir}, {"assets_dir", assets_dir},
            {"tls_cert_file", tls_cert_file},
            {"tls_key_file", tls_key_file},
            {"node_id", node_id}, {"docker_socket", docker_socket},
            {"podman_socket", podman_socket},
            {"container_image", container_image},
            {"kv_origin", kv_origin}],
    Bins = [{"operator_secret", operator_secret},
            {"data_token", data_token},
            {"operator_token", operator_token},
            {"admin_token", admin_token},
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
        V -> case parse_int_in_range(V, int_range(Key)) of
                 {ok, I} -> application:set_env(nestd, Env, I), ok;
                 error -> {error, {invalid_config_value, Key, V}}
             end
    end.

parse_int_in_range(V, {Lo, Hi}) ->
    case (catch list_to_integer(string:trim(V))) of
        I when is_integer(I), I >= Lo, I =< Hi -> {ok, I};
        _ -> error
    end.

set_str(Cfg, Key, Env) ->
    case maps:get(Key, Cfg, none) of
        none -> ok;
        "" -> {error, {invalid_config_value, Key, ""}};
        V -> application:set_env(nestd, Env, V), ok
    end.
%% Secrets normalised to binary wherever they came from.
%% An explicitly empty secret is a config error, not "unset".
set_bin(Cfg, Key, Env) ->
    case maps:get(Key, Cfg, none) of
        none -> ok;
        "" -> {error, {invalid_config_value, Key, ""}};
        V ->
            %% Credential values in the file must be valid even
            %% when an env var would override them (same as
            %% integer config): a short token on disk is a
            %% config error, not silently masked.
            MinLen = case Key of
                         "secret_store_key" -> 1;
                         _ -> 16
                     end,
            case length(V) >= MinLen of
                true ->
                    application:set_env(nestd, Env,
                                        list_to_binary(V)), ok;
                false ->
                    {error, {invalid_config_value, Key, V}}
            end
    end.
set_bool(Cfg, Key, Env) ->
    case maps:get(Key, Cfg, none) of
        none -> ok;
        V -> case bool_word(V) of
                 {ok, B} -> application:set_env(nestd, Env, B), ok;
                 error -> {error, {invalid_config_value, Key, V}}
             end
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
    %% "features: banana" (flat value) and "features.pg: banana"
    %% must fail boot, not silently disable/ignore.
    Flat = maps:get("features", Cfg, ""),
    Bad = [{K, V} || {K, V} <- maps:to_list(Cfg),
                     lists:prefix("features.", K),
                     bool_word(V) =:= error],
    if Flat =/= "" -> {error, {invalid_config_value, "features", Flat}};
       Bad =/= [] ->
           [{K, V} | _] = lists:sort(Bad),
           {error, {invalid_config_value, K, V}};
       true ->
           Features = nestd_features:from_config(Cfg),
           case maps:size(Features) of
               0 -> ok;
               _ -> application:set_env(nestd, features, Features), ok
           end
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
             fun() -> env_int("NESTD_TLS_PORT", tls_port) end,
             fun() -> env_str("NESTD_TLS_CERT_FILE", tls_cert_file) end,
             fun() -> env_str("NESTD_TLS_KEY_FILE", tls_key_file) end,
             fun() -> env_str("NESTD_STORE_DIR", store_dir) end,
             fun() -> env_bin("NESTD_OPERATOR_SECRET", operator_secret) end,
             fun() -> env_bin("NESTD_DATA_TOKEN", data_token) end,
             fun() -> env_bin("NESTD_OPERATOR_TOKEN", operator_token) end,
             fun() -> env_bin("NESTD_ADMIN_TOKEN", admin_token) end,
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
        V -> Key = atom_to_list(Env),
             %% Env 0 = ephemeral listener (tests/CI alongside a
             %% running daemon); config-file ports stay 1..65535.
             Range = case Env of
                         http_port -> {0, 65535};
                         ws_port -> {0, 65535};
                         _ -> int_range(Key)
                     end,
             case parse_int_in_range(V, Range) of
                 {ok, I} -> application:set_env(nestd, Env, I), ok;
                 error -> {error, {invalid_env_value, Name, V}}
             end
    end.
env_str(Name, Env) ->
    case os:getenv(Name) of
        false -> ok;
        "" -> {error, {invalid_env_value, Name, ""}};
        V -> application:set_env(nestd, Env, V), ok
    end.
env_bin(Name, Env) ->
    case os:getenv(Name) of
        false -> ok;
        "" -> {error, {invalid_env_value, Name, ""}};
        V -> application:set_env(nestd, Env, list_to_binary(V)), ok
    end.
