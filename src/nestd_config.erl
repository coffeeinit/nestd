%% Minimal nestd.yml parser: flat "key: value" lines, # comments.
%% Strict mode rejects unknown keys so typos fail at load, not
%% silently at runtime.
-module(nestd_config).
-export([load/1, get/3, known_keys/0, validate/1, validate/2,
         load_strict/1, load_strict/2, store_backend_config/1]).

load(Path) ->
    {ok, Bin} = file:read_file(Path),
    Lines = binary:split(Bin, <<"\n">>, [global]),
    {Map, _} = lists:foldl(fun parse_fold/2, {#{}, false}, Lines),
    Map.
%% `features:` section: indented `name: on|off` -> "features.name".
parse_fold(Line, {Map, InFeatures}) ->
    Trimmed = string:trim(Line),
    case Trimmed of
        <<>> -> {Map, InFeatures};
        <<"#", _/binary>> -> {Map, InFeatures};
        <<"features:">> -> {Map, true};
        _ ->
            Indented = case Line of
                           <<C, _/binary>> when C =:= $\s; C =:= $\t -> true;
                           _ -> false
                       end,
            case parse_line(Trimmed) of
                skip -> {Map, InFeatures andalso Indented};
                {K, V} when InFeatures, Indented ->
                    {Map#{"features." ++ K => V}, true};
                {K, V} -> {Map#{K => V}, false}
            end
    end.
parse_line(<<>>) -> skip;
parse_line(<<"#", _/binary>>) -> skip;
parse_line(L) ->
    case binary:split(L, <<":">>) of
        [K, V] -> {string:trim(binary_to_list(K)),
                   string:trim(binary_to_list(V))};
        _ -> skip
    end.
get(Cfg, Key, Default) -> maps:get(Key, Cfg, Default).

known_keys() ->
    ["http_port", "ws_port", "store_dir", "idle_ms", "lease_ttl_ms",
     "assets_dir", "node_id", "max_body_bytes", "operator_secret", "data_token", "rpc_bindings",
     "bucket_endpoint", "bucket", "bucket_access", "bucket_secret",
     "bucket_region", "store_backend", "secret_store_key",
     "cell_state_backend", "peer_port", "peer_secret",
     "container_backend", "docker_socket", "podman_socket",
     "container_image", "features",
     "cell_history_cap", "max_connections", "http_rate_per_sec",
     "http_max_inflight", "sqlite_pool_size", "queue_sync",
     "data_auth", "kv_origin", "control_enabled",
     "control_secret", "control_rotation_grace_ms"] ++
    ["features." ++ atom_to_list(F) || F <- nestd_features:known()].

%% validate(Cfg[, ExtraKeys]) -> ok | {error, {unknown_keys, [K]}}
validate(Cfg) -> validate(Cfg, []).
validate(Cfg, ExtraKeys) ->
    Known = known_keys() ++ ExtraKeys,
    Unknown = lists:sort([K || K <- maps:keys(Cfg),
                               not lists:member(K, Known)]),
    case Unknown of
        [] -> ok;
        _ -> {error, {unknown_keys, Unknown}}
    end.

load_strict(Path) -> load_strict(Path, []).
load_strict(Path, ExtraKeys) ->
    Cfg = load(Path),
    case validate(Cfg, ExtraKeys) of
        ok -> {ok, Cfg};
        E -> E
    end.

%% store_backend_config(Cfg) -> {ok, local}
%%                             | {ok, {bucket, BucketCfg}}
%%                             | {error, {invalid_store_backend, V}}
%%                             | {error, {missing_bucket_config, [Key]}}
%% Config keys: store_backend: local|bucket (default local),
%% bucket_endpoint, bucket, bucket_access, bucket_secret,
%% bucket_region (default us-east-1). BucketCfg is the map
%% nestd_s3/nestd_bucket_store take. Empty values count missing.
%% Pure: applies nothing; nestd_fleet:apply_config/1 installs it.
store_backend_config(Cfg) when is_map(Cfg) ->
    case get(Cfg, "store_backend", "local") of
        "local" -> {ok, local};
        "bucket" ->
            Required = ["bucket_endpoint", "bucket",
                        "bucket_access", "bucket_secret"],
            Missing = [K || K <- Required,
                            get(Cfg, K, "") =:= ""],
            case Missing of
                [] ->
                    {ok, {bucket,
                          #{endpoint => get(Cfg, "bucket_endpoint", ""),
                            bucket => get(Cfg, "bucket", ""),
                            access => get(Cfg, "bucket_access", ""),
                            secret => get(Cfg, "bucket_secret", ""),
                            region => get(Cfg, "bucket_region",
                                          "us-east-1")}}};
                _ -> {error, {missing_bucket_config, Missing}}
            end;
        Other -> {error, {invalid_store_backend, Other}}
    end;
store_backend_config(_) -> {error, {invalid_config, not_a_map}}.
