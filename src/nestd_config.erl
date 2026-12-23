%% Minimal nestd.yml parser: flat "key: value" lines, # comments.
%% Strict mode rejects unknown keys so typos fail at load, not
%% silently at runtime.
%% v1.2.1 chaos hardening: load_strict/1 also rejects a missing
%% or unreadable file, invalid UTF-8, malformed lines (no colon,
%% empty/illegal key) and duplicate keys, all as typed
%% {error,_} instead of a badmatch crash or silently keeping
%% the last duplicate. load/1 stays lenient (map only) for
%% backward compat but raises error({config_read,Path,Reason})
%% on IO failure instead of badmatch.
-module(nestd_config).
-export([load/1, get/3, known_keys/0, validate/1, validate/2,
         load_strict/1, load_strict/2, store_backend_config/1]).

load(Path) ->
    case parse_file(Path) of
        {ok, Map, _Problems} -> Map;
        {error, _} = E -> error(E)
    end.

%% parse_file -> {ok, Map, Problems} | {error, {config_read,_,_}}
%% Problems = [{malformed_line, LineNo, Line} |
%%             {duplicate_key, Key}]
parse_file(Path) ->
    case file:read_file(Path) of
        {error, Reason} -> {error, {config_read, Path, Reason}};
        {ok, Bin0} ->
            Bin = case Bin0 of
                      <<16#EF, 16#BB, 16#BF, Rest/binary>> -> Rest;
                      _ -> Bin0
                  end,
            case unicode:characters_to_binary(Bin) of
                {error, _, _} -> {error, {config_encoding, Path}};
                {incomplete, _, _} -> {error, {config_encoding, Path}};
                _ ->
                    Lines = binary:split(Bin, <<"\n">>, [global]),
                    Numbered = lists:zip(
                                 lists:seq(1, length(Lines)), Lines),
                    {Map, _InF, Problems} =
                        lists:foldl(fun parse_fold/2,
                                    {#{}, false, []}, Numbered),
                    {ok, Map, lists:reverse(Problems)}
            end
    end.

%% `features:` section: indented `name: on|off` -> "features.name".
parse_fold({LineNo, Line}, {Map, InFeatures, Problems}) ->
    Trimmed = string:trim(Line),
    case Trimmed of
        <<>> -> {Map, InFeatures, Problems};
        <<"#", _/binary>> -> {Map, InFeatures, Problems};
        <<"features:">> -> {Map, true, Problems};
        _ ->
            Indented = case Line of
                           <<C, _/binary>> when C =:= $\s; C =:= $\t -> true;
                           _ -> false
                       end,
            case parse_line(Trimmed) of
                malformed ->
                    {Map, InFeatures andalso Indented,
                     [{malformed_line, LineNo,
                       binary_to_list(Trimmed)} | Problems]};
                {K, V} ->
                    Key = case InFeatures andalso Indented of
                              true -> "features." ++ K;
                              false -> K
                          end,
                    NextInF = InFeatures andalso Indented,
                    %% Lenient load/1 keeps last-wins; strict
                    %% rejects the duplicate outright.
                    Problems2 = case maps:is_key(Key, Map) of
                                    true -> [{duplicate_key, Key}
                                             | Problems];
                                    false -> Problems
                                end,
                    {Map#{Key => V}, NextInF, Problems2}
            end
    end.
parse_line(L) ->
    case binary:split(L, <<":">>) of
        [K0, V] ->
            K = string:trim(binary_to_list(K0)),
            case valid_key(K) of
                true -> {K, string:trim(binary_to_list(V))};
                false -> malformed
            end;
        _ -> malformed
    end.
valid_key("") -> false;
valid_key(K) ->
    lists:all(fun(C) -> (C >= $a andalso C =< $z) orelse
                        (C >= $A andalso C =< $Z) orelse
                        (C >= $0 andalso C =< $9) orelse
                        C =:= $_ orelse C =:= $. orelse C =:= $-
              end, K).

get(Cfg, Key, Default) -> maps:get(Key, Cfg, Default).

known_keys() ->
    ["http_port", "ws_port", "tls_port", "tls_cert_file",
     "tls_key_file", "operator_token", "admin_token", "store_dir", "idle_ms", "lease_ttl_ms",
     "assets_dir", "node_id", "max_body_bytes", "operator_secret", "data_token", "rpc_bindings",
     "bucket_endpoint", "bucket", "bucket_access", "bucket_secret",
     "bucket_region", "store_backend", "secret_store_key",
     "cell_state_backend", "peer_port", "peer_secret",
     "container_backend", "docker_socket", "podman_socket",
     "container_image", "features",
     "cell_history_cap", "cell_history_max_bytes",
     "cell_delta_compact_after",
     "max_resident_cells",
     "guest_max_output_bytes", "sqlite_max_output_bytes",
     "max_connections", "http_rate_per_sec",
     "http_max_inflight", "max_inflight_body_bytes",
     "sqlite_pool_size", "queue_sync",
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
    case parse_file(Path) of
        {error, _} = E -> E;
        {ok, _Cfg, [{malformed_line, _, _} | _] = Problems} ->
            {error, {malformed_config, Problems}};
        {ok, _Cfg, [{duplicate_key, _} | _] = Problems} ->
            {error, {duplicate_config_keys,
                     [K || {duplicate_key, K} <- Problems]}};
        {ok, Cfg, []} ->
            case validate(Cfg, ExtraKeys) of
                ok -> {ok, Cfg};
                E -> E
            end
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
