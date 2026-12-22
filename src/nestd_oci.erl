%% OCI/Docker registry client over httpc (distribution spec v2).
%% parse_ref/1, token flow from WWW-Authenticate Bearer challenge,
%% manifest GET (OCI + Docker manifest accept), blob GET, layer tar
%% listing via erl_tar (gzip layers decompressed), convert hook fun.
%% Opts: #{base_url => "http://127.0.0.1:5000",  %% override (tests/private)
%%         username => _, password => _, timeout => Ms,
%%         convert => fun((PullResult) -> Converted)}
%% Typed errors: {invalid_ref,_} {http_status,Code,Body}
%%               {auth_failed,_} {bad_manifest,_} {bad_tar,_}
-module(nestd_oci).
-export([parse_ref/1, parse_www_authenticate/1, fetch_manifest/2,
         fetch_blob/3, list_tar/1, pull/2]).

-define(ACCEPT, "application/vnd.oci.image.manifest.v1+json, "
                "application/vnd.docker.distribution.manifest.v2+json, "
                "application/vnd.oci.image.index.v1+json, "
                "application/vnd.docker.distribution.manifest.list.v2+json").

parse_ref(Ref) when is_binary(Ref) -> parse_ref(binary_to_list(Ref));
parse_ref(Ref) when is_list(Ref), Ref =/= "" ->
    {NamePart, Digest} = case string:split(Ref, "@") of
                             [N, D] -> {N, D};
                             [N] -> {N, none}
                         end,
    Segments = string:split(NamePart, "/", all),
    {Registry, RepoSegs} =
        case Segments of
            [First | Rest] when Rest =/= [] ->
                case is_registry(First) of
                    true -> {First, Rest};
                    false -> {"docker.io", Segments}
                end;
            _ -> {"docker.io", Segments}
        end,
    RepoSegs2 = case {Registry, RepoSegs} of
                    {"docker.io", [_]} -> ["library" | RepoSegs];
                    _ -> RepoSegs
                end,
    Last = lists:last(RepoSegs2),
    {RepoLast, Tag} = case string:split(Last, ":", trailing) of
                          [R, T] when T =/= "" -> {R, T};
                          _ -> {Last, "latest"}
                      end,
    Repo = string:join(lists:droplast(RepoSegs2) ++ [RepoLast], "/"),
    case Repo =:= "" orelse lists:member("", string:split(Repo, "/", all)) of
        true -> {error, {invalid_ref, Ref}};
        false ->
            Reference = case Digest of none -> Tag; _ -> Digest end,
            {ok, #{registry => Registry, repository => Repo, tag => Tag,
                   digest => Digest, reference => Reference,
                   base_url => default_base(Registry)}}
    end;
parse_ref(Ref) -> {error, {invalid_ref, Ref}}.

is_registry(S) ->
    lists:member($., S) orelse lists:member($:, S) orelse S =:= "localhost".

default_base("docker.io") -> "https://registry-1.docker.io";
default_base(Host) ->
    case string:prefix(Host, "localhost") of
        nomatch -> "https://" ++ Host;
        _ -> "http://" ++ Host
    end.

parse_www_authenticate(Value) when is_binary(Value) ->
    parse_www_authenticate(binary_to_list(Value));
parse_www_authenticate(Value) ->
    case string:trim(Value) of
        "Bearer " ++ Params ->
            Pairs = [string:split(string:trim(P), "=") ||
                        P <- string:split(Params, ",", all)],
            Map = maps:from_list([{K, string:trim(V, both, "\"")} ||
                                     [K, V] <- Pairs]),
            case maps:get("realm", Map, none) of
                none -> {error, missing_realm};
                _ -> {ok, Map}
            end;
        _ -> {error, {unsupported_auth_challenge, Value}}
    end.

base(Parsed, Opts) -> maps:get(base_url, Opts, maps:get(base_url, Parsed)).

fetch_manifest(Ref, Opts) ->
    with_parsed(Ref, fun(P) ->
        Url = base(P, Opts) ++ "/v2/" ++ maps:get(repository, P) ++
              "/manifests/" ++ maps:get(reference, P),
        case authed_get(Url, [{"accept", ?ACCEPT}], Opts) of
            {ok, _Headers, Body} ->
                try {ok, nestd_json:decode(Body)}
                catch _:_ -> {error, {bad_manifest, Body}} end;
            E -> E
        end
    end).

fetch_blob(Ref, Digest, Opts) when is_binary(Digest) ->
    fetch_blob(Ref, binary_to_list(Digest), Opts);
fetch_blob(Ref, Digest, Opts) ->
    with_parsed(Ref, fun(P) ->
        Url = base(P, Opts) ++ "/v2/" ++ maps:get(repository, P) ++
              "/blobs/" ++ Digest,
        case authed_get(Url, [], Opts) of
            {ok, _Headers, Body} -> {ok, Body};
            E -> E
        end
    end).

with_parsed(Ref, Fun) when is_map(Ref) -> Fun(Ref);
with_parsed(Ref, Fun) ->
    case parse_ref(Ref) of {ok, P} -> Fun(P); E -> E end.

%% GET; on 401 Bearer challenge fetch token then retry once.
authed_get(Url, Headers, Opts) ->
    case http_get(Url, Headers, Opts) of
        {ok, 200, RespHeaders, Body} -> {ok, RespHeaders, Body};
        {ok, 401, RespHeaders, _Body} ->
            case header("www-authenticate", RespHeaders) of
                none -> {error, {auth_failed, no_challenge}};
                Challenge ->
                    case fetch_token(Challenge, Opts) of
                        {ok, Token} ->
                            case http_get(Url, [{"authorization",
                                                 "Bearer " ++ Token} | Headers],
                                          Opts) of
                                {ok, 200, H2, B2} -> {ok, H2, B2};
                                {ok, Code, _, B2} -> {error, {http_status, Code, B2}};
                                E -> E
                            end;
                        E -> E
                    end
            end;
        {ok, Code, _, Body} -> {error, {http_status, Code, Body}};
        E -> E
    end.

fetch_token(Challenge, Opts) ->
    case parse_www_authenticate(Challenge) of
        {error, R} -> {error, {auth_failed, R}};
        {ok, Params} ->
            Realm = maps:get("realm", Params),
            Query = [{K, maps:get(K, Params)} ||
                        K <- ["service", "scope"], maps:is_key(K, Params)],
            Sep = case lists:member($?, Realm) of true -> "&"; false -> "?" end,
            Url = Realm ++ Sep ++
                  string:join([K ++ "=" ++ uri_string:quote(V) ||
                                  {K, V} <- Query], "&"),
            Headers = case {maps:get(username, Opts, none),
                            maps:get(password, Opts, none)} of
                          {U, Pw} when U =/= none ->
                              Cred = base64:encode_to_string(U ++ ":" ++ Pw),
                              [{"authorization", "Basic " ++ Cred}];
                          _ -> []
                      end,
            case http_get(Url, Headers, Opts) of
                {ok, 200, _, Body} ->
                    try nestd_json:decode(Body) of
                        M ->
                            case maps:get(<<"token">>, M,
                                          maps:get(<<"access_token">>, M, none)) of
                                none -> {error, {auth_failed, no_token_in_response}};
                                T -> {ok, binary_to_list(T)}
                            end
                    catch _:_ -> {error, {auth_failed, bad_token_response}} end;
                {ok, Code, _, Body} -> {error, {auth_failed, {http_status, Code, Body}}};
                E -> E
            end
    end.

http_get(Url, Headers, Opts) ->
    {ok, _} = application:ensure_all_started(inets),
    {ok, _} = application:ensure_all_started(ssl),
    Timeout = maps:get(timeout, Opts, 30000),
    case httpc:request(get, {Url, Headers},
                       [{timeout, Timeout}, {autoredirect, true}],
                       [{body_format, binary}]) of
        {ok, {{_, Code, _}, RespHeaders, Body}} -> {ok, Code, RespHeaders, Body};
        {error, R} -> {error, {http_failed, R}}
    end.

header(Name, Headers) ->
    case [V || {K, V} <- Headers, string:lowercase(K) =:= Name] of
        [V | _] -> V;
        [] -> none
    end.

list_tar(<<16#1f, 16#8b, _/binary>> = Gz) ->
    try list_tar(zlib:gunzip(Gz))
    catch _:_ -> {error, {bad_tar, gzip}} end;
list_tar(Bin) when is_binary(Bin) ->
    case erl_tar:table({binary, Bin}, []) of
        {ok, Names} -> {ok, Names};
        {error, R} -> {error, {bad_tar, R}}
    end.

%% Full pull: manifest -> config blob -> layer blobs + tar listings.
%% Opts convert fun receives the result map and its return is the result.
pull(Ref, Opts) ->
    with_parsed(Ref, fun(P) ->
        case fetch_manifest(P, Opts) of
            {error, _} = E -> E;
            {ok, Manifest} -> pull_layers(P, Manifest, Opts)
        end
    end).

pull_layers(P, Manifest, Opts) ->
    Config = case maps:get(<<"config">>, Manifest, none) of
                 #{<<"digest">> := D} ->
                     case fetch_blob(P, D, Opts) of
                         {ok, B} -> B;
                         {error, _} = Err -> Err
                     end;
                 _ -> none
             end,
    case Config of
        {error, _} = ConfigErr -> ConfigErr;
        _ ->
            Layers = maps:get(<<"layers">>, Manifest, []),
            case pull_each(P, Layers, Opts, []) of
                {error, _} = LayerErr -> LayerErr;
                {ok, Pulled} ->
                    Result = #{ref => P, manifest => Manifest,
                               config => Config, layers => Pulled},
                    case maps:get(convert, Opts, none) of
                        F when is_function(F, 1) -> {ok, F(Result)};
                        _ -> {ok, Result}
                    end
            end
    end.

pull_each(_, [], _, Acc) -> {ok, lists:reverse(Acc)};
pull_each(P, [#{<<"digest">> := D} = Layer | Rest], Opts, Acc) ->
    case fetch_blob(P, D, Opts) of
        {error, _} = E -> E;
        {ok, Blob} ->
            Files = case list_tar(Blob) of
                        {ok, Names} -> Names;
                        {error, _} -> []
                    end,
            Entry = #{digest => D,
                      media_type => maps:get(<<"mediaType">>, Layer, <<>>),
                      size => byte_size(Blob), blob => Blob, files => Files},
            pull_each(P, Rest, Opts, [Entry | Acc])
    end;
pull_each(_, [Bad | _], _, _) -> {error, {bad_layer, Bad}}.
