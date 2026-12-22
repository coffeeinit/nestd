%% Pure-Erlang SigV4 signer + conditional S3 operations via httpc.
%% Typed results: applied | conflict (clean 412) | ambiguous (timeout/5xx,
%% caller must reconcile, never blind-retry a CAS).
-module(nestd_s3).
-export([sign/1, put_conditional/4, get/2, head/2, delete/2, diagnose/1]).

%% sign(#{method,host,path,query,headers,body,access,secret,region,service,datetime})
%% -> #{authorization, signed_headers, signature, canonical_request}
sign(O) ->
    Method = maps:get(method, O), Host = maps:get(host, O),
    Path = maps:get(path, O, "/"), Query = maps:get(query, O, ""),
    Body = maps:get(body, O, <<>>),
    DateTime = maps:get(datetime, O), Date = lists:sublist(DateTime, 8),
    Region = maps:get(region, O, "us-east-1"),
    Service = maps:get(service, O, "s3"),
    Headers = maps:get(headers, O, []),
    PayloadHash = hex(crypto:hash(sha256, Body)),
    All = lists:sort([{string:lowercase(K), string:trim(V)}
                      || {K, V} <- [{"host", Host} | Headers]]),
    CanonHeaders = [[K, ":", V, "\n"] || {K, V} <- All],
    SignedHeaders = string:join([K || {K, _} <- All], ";"),
    Canon = iolist_to_binary([Method, "\n", Path, "\n", Query, "\n",
                              CanonHeaders, "\n", SignedHeaders, "\n", PayloadHash]),
    Scope = string:join([Date, Region, Service, "aws4_request"], "/"),
    ToSign = iolist_to_binary(["AWS4-HMAC-SHA256\n", DateTime, "\n", Scope, "\n",
                               hex(crypto:hash(sha256, Canon))]),
    K1 = hmac("AWS4" ++ maps:get(secret, O), Date),
    K2 = hmac(K1, Region), K3 = hmac(K2, Service), K4 = hmac(K3, "aws4_request"),
    Sig = hex(hmac(K4, ToSign)),
    Auth = "AWS4-HMAC-SHA256 Credential=" ++ maps:get(access, O) ++ "/" ++ Scope
           ++ ", SignedHeaders=" ++ SignedHeaders ++ ", Signature=" ++ Sig,
    #{authorization => Auth, signature => Sig, signed_headers => SignedHeaders,
      canonical_request => Canon}.

hmac(Key, Data) -> crypto:mac(hmac, sha256, Key, Data).
hex(Bin) -> string:lowercase(binary_to_list(
    << <<(hexd(H)), (hexd(L))>> || <<H:4, L:4>> <= Bin >>)).
hexd(N) when N < 10 -> $0 + N; hexd(N) -> $a + N - 10.

%% Config: #{endpoint,bucket,access,secret,region}
request(Cfg, Method, Key, Body, ExtraHeaders) ->
    {ok, _} = application:ensure_all_started(inets),
    {ok, _} = application:ensure_all_started(ssl),
    Endpoint = maps:get(endpoint, Cfg), Bucket = maps:get(bucket, Cfg),
    Url = Endpoint ++ "/" ++ Bucket ++ "/" ++ encode_key(Key),
    Host = host_of(Endpoint),
    DateTime = datetime_now(),
    Signed = sign(#{method => Method, host => Host,
                    path => "/" ++ Bucket ++ "/" ++ encode_key(Key), body => Body,
                    headers => [{"x-amz-date", DateTime},
                                {"x-amz-content-sha256",
                                 hex(crypto:hash(sha256, Body))} | ExtraHeaders],
                    access => maps:get(access, Cfg), secret => maps:get(secret, Cfg),
                    region => maps:get(region, Cfg, "us-east-1"),
                    service => "s3", datetime => DateTime}),
    Headers = [{"Authorization", maps:get(authorization, Signed)},
               {"x-amz-date", DateTime},
               {"x-amz-content-sha256", hex(crypto:hash(sha256, Body))}
               | ExtraHeaders],
    Req = case Method of
              "PUT" -> {Url, Headers, "application/octet-stream", Body};
              _ -> {Url, Headers}
          end,
    M = list_to_atom(string:lowercase(Method)),
    case httpc:request(M, Req, [{timeout, 15000}], [{body_format, binary}]) of
        {ok, {{_, Code, _}, RespHeaders, RespBody}} -> {ok, Code, RespHeaders, RespBody};
        {error, Reason} -> {error, ambiguous, Reason}
    end.

%% Condition: none (If-None-Match: *) | {etag, ETag}
put_conditional(Cfg, Key, Body, Condition) ->
    Extra = case Condition of
                none -> [{"If-None-Match", "*"}];
                {etag, E} -> [{"If-Match", E}]
            end,
    case request(Cfg, "PUT", Key, Body, Extra) of
        {ok, Code, Headers, _} when Code >= 200, Code < 300 ->
            %% Missing ETag = ambiguous: never HEAD-adopt a version
            %% another writer may have just created. Backends must
            %% return ETag on conditional PUT (diagnose proves it).
            case proplists:get_value("etag", Headers) of
                undefined -> {error, ambiguous, missing_etag};
                ETag -> {applied, ETag}
            end;
        {ok, 412, _, _} -> conflict;
        {ok, 409, _, _} -> conflict;
        {ok, Code, _, _} -> {error, ambiguous, {http, Code}};
        {error, ambiguous, R} -> {error, ambiguous, R}
    end.

get(Cfg, Key) ->
    case request(Cfg, "GET", Key, <<>>, []) of
        {ok, 200, Headers, Body} -> {ok, proplists:get_value("etag", Headers), Body};
        {ok, 404, _, _} -> not_found;
        {ok, Code, _, _} -> {error, ambiguous, {http, Code}};
        E -> E
    end.

head(Cfg, Key) ->
    case request(Cfg, "HEAD", Key, <<>>, []) of
        {ok, 200, Headers, _} -> {ok, proplists:get_value("etag", Headers)};
        {ok, 404, _, _} -> not_found;
        {ok, Code, _, _} -> {error, ambiguous, {http, Code}};
        E -> E
    end.

delete(Cfg, Key) ->
    case request(Cfg, "DELETE", Key, <<>>, []) of
        {ok, Code, _, _} when Code >= 200, Code < 300 -> ok;
        {ok, 404, _, _} -> ok;
        {ok, Code, _, _} -> {error, ambiguous, {http, Code}};
        E -> E
    end.

%% Probe: conditional writes must be honoured or fleet safety is void.
diagnose(Cfg) ->
    Key = "probe/nestd-diagnose-" ++
          integer_to_list(erlang:system_time(microsecond)) ++ "-" ++
          integer_to_list(erlang:unique_integer([positive])),
    R1 = put_conditional(Cfg, Key, <<"a">>, none),
    R2 = put_conditional(Cfg, Key, <<"b">>, none), %% must conflict
    case {R1, R2} of
        {{applied, _}, conflict} -> {ok, conditional_writes_honoured};
        _ -> {error, {conditional_writes_not_honoured, R1, R2}}
    end.

host_of(Url) ->
    case string:split(Url, "://") of
        [_, Rest] -> hd(string:split(Rest, "/"));
        _ -> Url
    end.

datetime_now() ->
    {{Y, Mo, D}, {H, Mi, S}} = calendar:universal_time(),
    lists:flatten(io_lib:format("~4..0w~2..0w~2..0wT~2..0w~2..0w~2..0wZ",
                                [Y, Mo, D, H, Mi, S])).

%% Percent-encode key segments (keep / separators): spaces, ?,
%% #, %, non-ASCII etc. cannot break SigV4 canonical path or URL.
encode_key(Key) ->
    string:join([uri_string:quote(Seg)
                 || Seg <- string:split(Key, "/", all)], "/").
