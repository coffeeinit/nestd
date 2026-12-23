%% HTTP/1.1 JSON API over gen_tcp.
%% Routes: /health /metrics /assets/* /cell/:c/:i/message|state
%% /kv/:ns/:key /queue/:name/push|pull /pubsub/:topic/publish
%% /rpc/:binding/:id /sql/:db/:table /fleet/owner/:c/:i
%% /deploy/current /operator/status (HMAC-signed if secret set)
%% v1.2.1 chaos hardening: strict request line/header grammar
%% (method token, origin-form path, HTTP/1.0|1.1, no obs-fold,
%% no Transfer-Encoding ambiguity, single Host), and every
%% route exception becomes a JSON 500/503 response instead of
%% a crashed connection process with an empty reply.
-module(nestd_http).
-behaviour(gen_server).
-export([start_link/0, port/0, bind_ip/0, route/4, status_text/1,
         valid_request/2, parse_headers/1, content_length/1,
         recv_request/4, preauth/3, reserve_body/1,
         release_body/1, ensure_body_budget/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
%% Env wins so CLI client commands (cell send/list/inspect, which
%% do not start the app) target the same port as the daemon.
port() ->
    %% Configured 0 = ephemeral (tests): report the actual
    %% bound port once listening, never a guessed fixed port.
    case persistent_term:get({nestd_actual_port, http_port}, undefined) of
        P when is_integer(P), P > 0 -> P;
        _ -> configured_port()
    end.
configured_port() ->
    case os:getenv("NESTD_HTTP_PORT") of
        false -> application:get_env(nestd, http_port, 8787);
        V -> case (catch list_to_integer(string:trim(V))) of
                 I when is_integer(I), I >= 0, I =< 65535 -> I;
                 _ -> application:get_env(nestd, http_port, 8787)
             end
    end.

%% Bind 127.0.0.1 by default; NESTD_BIND=0.0.0.0 explicit public.
bind_ip() ->
    case os:getenv("NESTD_BIND") of
        false -> {127, 0, 0, 1};
        "0.0.0.0" -> {0, 0, 0, 0};
        Ip -> case inet:parse_address(Ip) of
                  {ok, Addr} -> Addr; _ -> {127, 0, 0, 1} end
    end.
init([]) ->
    ensure_body_budget(),
    {ok, Listen} = gen_tcp:listen(configured_port(), [binary, {active, false},
                                           {ip, bind_ip()},
                                           {reuseaddr, true}, {packet, raw},
                                           {backlog, 1024}]),
    {ok, Actual} = inet:port(Listen),
    persistent_term:put({nestd_actual_port, http_port}, Actual),
    spawn_link(fun() -> accept(Listen) end),
    {ok, Listen}.

accept(Listen) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            Max = application:get_env(nestd, max_connections, 10000),
            case conn_count(1) > Max of
                true -> conn_count(-1), gen_tcp:close(Sock);
                false -> spawn(fun() -> try handle_conn(Sock)
                                        after conn_count(-1) end end)
            end,
            accept(Listen);
        {error, _} -> ok
    end.
conn_count(Delta) ->
    case ets:info(nestd_http_conns) of
        undefined -> try ets:new(nestd_http_conns, [named_table, public])
                     catch _:_ -> ok end;
        _ -> ok
    end,
    ets:update_counter(nestd_http_conns, count, Delta, {count, 0}).

handle_conn(Sock) ->
    T0 = erlang:monotonic_time(millisecond),
    Deadline = T0 + application:get_env(nestd, http_deadline_ms, 30000),
    case recv_request(gen_tcp, Sock, <<>>, Deadline) of
        {ok, Method, Path, Headers, Body, Reserved} ->
            try handle_request(Sock, Method, Path, Headers, Body, T0)
            after release_body(Reserved) end;
        {reject, {Code, CType, Resp}} ->
            gen_tcp:send(Sock, ["HTTP/1.1 ", integer_to_binary(Code),
                                " ", status_text(Code),
                                "\r\nContent-Type: ", CType,
                                "\r\nX-Content-Type-Options: nosniff",
                                "\r\nContent-Length: ",
                                integer_to_binary(byte_size(Resp)),
                                "\r\nConnection: close\r\n\r\n", Resp]);
        {error, body_too_large} ->
            gen_tcp:send(Sock, "HTTP/1.1 413 Payload Too Large\r\n"
                               "Content-Length: 0\r\nConnection: close\r\n\r\n");
        {error, bad_request} ->
            gen_tcp:send(Sock, "HTTP/1.1 400 Bad Request\r\n"
                               "Content-Type: application/json\r\n"
                               "X-Content-Type-Options: nosniff\r\n"
                               "Content-Length: 21\r\nConnection: close\r\n\r\n"
                               "{\"error\":\"bad_request\"}");
        _ -> ok
    end,
    gen_tcp:close(Sock).

handle_request(Sock, Method, Path, Headers, Body, T0) ->
            catch nestd_telemetry:inc(http_requests),
            {Code, CType, Resp} =
                try route(Method, Path, Headers, Body) of
                    {C, T, R} when is_integer(C), is_binary(R) -> {C, T, R};
                    _ -> json(500, #{error => <<"internal">>})
                catch throw:bad_json ->
                          json(400, #{error => <<"invalid_json">>});
                      _:_ -> json(500, #{error => <<"internal">>})
                end,
            Route = hd(segments(hd(binary:split(Path, <<"?">>))) ++ [<<>>]),
            catch nestd_telemetry:inc({http_route, Route, Code}),
            catch nestd_telemetry:observe(
                    http_duration_ms,
                    erlang:monotonic_time(millisecond) - T0),
            gen_tcp:send(Sock, ["HTTP/1.1 ", integer_to_binary(Code),
                                " ", status_text(Code),
                                "\r\nContent-Type: ", CType,
                                "\r\nX-Content-Type-Options: nosniff",
                                "\r\nContent-Length: ",
                                integer_to_binary(byte_size(Resp)),
                                "\r\nConnection: close\r\n\r\n", Resp]).

%% Separate header cap (64 KiB) and body cap (max_body_bytes),
%% one total deadline for head+body (slow-loris bounded).
%% Shared by plain HTTP and TLS (Transport = gen_tcp | ssl):
%% header-stage pre-auth and the global in-flight body budget
%% must behave identically on both front doors.
%%
%% recv_request/4 -> {ok, Method, Path, Headers, Body, Reserved}
%%   | {reject, {Code, CType, Resp}} | {error, Reason}.
%% Reserved bytes stay charged to the budget until the caller
%% releases them after the response (release_body/1).
recv_request(Transport, Sock, Acc, Deadline) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Body] when byte_size(Head) =< 65536 ->
            case content_length(Head) of
                {error, bad_request} -> {error, bad_request};
                Len -> recv_head(Transport, Sock, Head, Body, Len,
                                 Deadline)
            end;
        [_Head, _Body] -> {error, bad_request};
        _ when byte_size(Acc) > 65536 -> {error, bad_request};
        _ -> recv_more(Transport, Sock, Acc, Deadline)
    end.

%% Grammar, pre-auth and budget are all decided from the head,
%% before a single body byte is read beyond what already
%% arrived with it.
recv_head(Transport, Sock, Head, Body, Len, Deadline) ->
    MaxBody = application:get_env(nestd, max_body_bytes, 67108864),
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    if Len > MaxBody -> {error, body_too_large};
       length(Lines) > 101 -> {error, bad_request};
       true ->
           [Line | HeaderLines] = Lines,
           case valid_request(Line, HeaderLines) of
               error -> {error, bad_request};
               {ok, Method, Path} ->
                   Headers = parse_headers(HeaderLines),
                   case preauth(Method, Path, Headers) of
                       {reject, _} = Reject -> Reject;
                       ok ->
                           case reserve_body(Len) of
                               {error, shed} ->
                                   {reject, json(503,
                                                 #{error =>
                                                       <<"shed">>})};
                               ok ->
                                   recv_body(Transport, Sock, Method,
                                             Path, Headers, Body, Len,
                                             Deadline)
                           end
                   end
           end
    end.

recv_body(_Transport, _Sock, Method, Path, Headers, Body, Len,
          _Deadline) when byte_size(Body) >= Len ->
    {ok, Method, Path, Headers, binary:part(Body, 0, Len), Len};
recv_body(Transport, Sock, Method, Path, Headers, Body, Len,
          Deadline) ->
    case recv_chunk(Transport, Sock, Deadline) of
        {ok, Data} ->
            recv_body(Transport, Sock, Method, Path, Headers,
                      <<Body/binary, Data/binary>>, Len, Deadline);
        {error, _} = E ->
            release_body(Len), E
    end.

recv_more(Transport, Sock, Acc, Deadline) ->
    case recv_chunk(Transport, Sock, Deadline) of
        {ok, Data} ->
            recv_request(Transport, Sock,
                         <<Acc/binary, Data/binary>>, Deadline);
        E -> E
    end.
recv_chunk(Transport, Sock, Deadline) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    case Remaining =< 0 of
        true -> {error, timeout};
        false -> Transport:recv(Sock, 0, min(Remaining, 5000))
    end.

%% --- header-stage pre-auth -----------------------------------
%% HMAC needs the body hash, so a plausible HMAC request is
%% let through to the budget + full verify in route/4. What
%% can be decided from headers alone is decided here, before
%% the body is read: public routes pass, Bearer credentials
%% are checked exactly as route/4 checks them, and a request
%% with no usable credential on an auth-required route is
%% 401/403 at the head. This mirrors route/4 exactly:
%% health + assets GET public, /operator/* under
%% auth_required (legacy HMAC fallback included), everything
%% else (incl. /metrics) under data_auth_required.
preauth(Method, Path0, Headers) ->
    [Path | _] = binary:split(Path0, <<"?">>),
    Segs = segments(Path),
    case {Method, Path} of
        {<<"GET">>, <<"/health">>} -> ok;
        {<<"GET">>, <<"/.well-known/nestd/health">>} -> ok;
        _ ->
            case Segs of
                [<<"assets">> | _] when Method =:= <<"GET">> -> ok;
                [<<"operator">> | _] ->
                    operator_preauth(Headers);
                _ -> data_preauth(Method, Segs, Headers)
            end
    end.

data_preauth(Method, Segs, Headers) ->
    case nestd_auth:data_auth_required() of
        false -> ok;
        true ->
            Required = nestd_auth:required_role(Method, Segs),
            case nestd_auth:bearer_role(Headers) of
                {ok, Role} ->
                    case nestd_auth:role_at_least(Role, Required) of
                        true -> ok;
                        false -> {reject, forbidden(Required)}
                    end;
                invalid -> {reject, unauthorized()};
                none ->
                    case hmac_plausible(Headers) of
                        true -> ok;
                        false -> {reject, unauthorized()}
                    end
            end
    end.

operator_preauth(Headers) ->
    case nestd_auth:auth_required() of
        false -> ok;
        true ->
            case nestd_auth:bearer_role(Headers) of
                {ok, Role} ->
                    case nestd_auth:role_at_least(Role, operator) of
                        true -> ok;
                        false -> {reject, forbidden(operator)}
                    end;
                _ ->
                    %% No/invalid Bearer: route/4 still tries
                    %% HMAC (role credentials, then the legacy
                    %% operator secret), so only a request with
                    %% no plausible HMAC headers is dead here.
                    case hmac_plausible(Headers) of
                        true -> ok;
                        false -> {reject, unauthorized()}
                    end
            end
    end.

unauthorized() -> json(401, #{error => <<"unauthorized">>}).
forbidden(Required) ->
    json(403, #{error => <<"forbidden">>,
                required_role => atom_to_binary(Required, utf8)}).

%% All three HMAC headers present and the timestamp inside
%% the 30s window: anything else fails verify/7 regardless of
%% the body, so it can fail here without reading the body.
hmac_plausible(Headers) ->
    Ts = maps:get(<<"x-nestd-ts">>, Headers, none),
    Nonce = maps:get(<<"x-nestd-nonce">>, Headers, none),
    Sig = maps:get(<<"x-nestd-signature">>, Headers, none),
    case {Ts, Nonce, Sig} of
        {none, _, _} -> false;
        {_, none, _} -> false;
        {_, _, none} -> false;
        _ ->
            case (catch binary_to_integer(Ts)) of
                I when is_integer(I) ->
                    abs(erlang:system_time(second) - I) =< 30;
                _ -> false
            end
    end.

%% --- global in-flight body budget -----------------------------
%% Total Content-Length reserved across all connections
%% (HTTP + TLS), charged before the body is read and released
%% after the response on every path. Bounds body memory no
%% matter how many connections present large bodies, HMAC or
%% not. max_inflight_body_bytes, default 256MiB; excess is
%% 503 shed. The per-request max_body_bytes is unchanged.
ensure_body_budget() ->
    case ets:info(nestd_http_body_budget) of
        undefined ->
            Heir = case whereis(nestd_sup) of
                       undefined -> [];
                       Sup -> [{heir, Sup, body_budget}]
                   end,
            try ets:new(nestd_http_body_budget,
                        [named_table, public] ++ Heir), ok
            catch _:_ -> ok end;
        _ -> ok
    end.

reserve_body(0) -> ok;
reserve_body(Len) ->
    ensure_body_budget(),
    Max = case application:get_env(nestd,
                                   max_inflight_body_bytes,
                                   268435456) of
              I when is_integer(I), I > 0 -> I;
              _ -> 268435456
          end,
    New = ets:update_counter(nestd_http_body_budget, inflight,
                             Len, {inflight, 0}),
    case New > Max of
        true ->
            release_body(Len),
            {error, shed};
        false -> ok
    end.

release_body(0) -> ok;
release_body(Len) ->
    case ets:info(nestd_http_body_budget) of
        undefined -> ok;
        _ ->
            _ = (catch ets:update_counter(
                         nestd_http_body_budget, inflight,
                         {2, -Len, 0, 0}, {inflight, 0})),
            ok
    end.

%% Strict request grammar. Anything else is a 400 before
%% routing/auth: no absolute-form, no control bytes, no
%% obs-fold, no Transfer-Encoding (chunked unsupported; TE+CL
%% ambiguity is a smuggling vector), at most one Host.
valid_request(Line, HeaderLines) ->
    case binary:split(Line, <<" ">>, [global]) of
        [Method, Path, Version]
          when Version =:= <<"HTTP/1.1">>; Version =:= <<"HTTP/1.0">> ->
            case valid_token(Method) andalso valid_path(Path) andalso
                 valid_headers(HeaderLines) of
                true -> {ok, Method, Path};
                false -> error
            end;
        _ -> error
    end.
valid_path(<<"/", _/binary>> = Path) ->
    byte_size(Path) =< 8192 andalso
    lists:all(fun(C) -> C > 32 andalso C < 127 end,
              binary_to_list(Path));
valid_path(_) -> false.
valid_token(<<>>) -> false;
valid_token(B) ->
    lists:all(fun(C) ->
                  (C >= $A andalso C =< $Z) orelse
                  (C >= $a andalso C =< $z) orelse
                  (C >= $0 andalso C =< $9) orelse
                  lists:member(C, "!#$%&'*+-.^_`|~")
              end, binary_to_list(B)).
valid_headers(Lines) ->
    length(Lines) =< 100 andalso
    lists:all(fun valid_header/1, Lines) andalso
    header_count(<<"transfer-encoding">>, Lines) =:= 0 andalso
    header_count(<<"host">>, Lines) =< 1.
valid_header(L) when byte_size(L) > 8192 -> false;
valid_header(<<C, _/binary>>) when C =:= $\s; C =:= $\t -> false;
valid_header(L) ->
    case binary:split(L, <<":">>) of
        [Name, Value] ->
            valid_token(Name) andalso
            lists:all(fun(C) -> C =:= $\t orelse
                                (C >= 32 andalso C < 127) end,
                      binary_to_list(Value));
        _ -> false
    end.
header_count(Name, Lines) ->
    length([1 || L <- Lines,
                 [K, _V] <- [binary:split(L, <<":">>)],
                 string:lowercase(K) =:= Name]).

parse_headers(Lines) ->
    maps:from_list([{string:lowercase(string:trim(K)), string:trim(V)}
                    || L <- Lines, [K, V] <- [binary:split(L, <<":">>)]]).
%% Strict: duplicate/invalid/negative content-length = 400.
%% Absent = 0 only for GET/HEAD/DELETE (checked by caller shape:
%% POST/PUT without length get Len 0 and empty body -> JSON 400).
content_length(Head) ->
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    Matches = [L || L <- Lines,
                    case binary:split(L, <<":">>) of
                        [Name, _] ->
                            string:lowercase(string:trim(Name)) =:=
                                <<"content-length">>;
                        _ -> false
                    end],
    case Matches of
        [] -> 0;
        [L] -> [_, V] = binary:split(L, <<":">>),
               Vs = string:trim(V),
               case (catch binary_to_integer(Vs)) of
                   I when is_integer(I), I >= 0 ->
                       case integer_to_binary(I) =:= Vs of
                           true -> I; false -> {error, bad_request} end;
                   _ -> {error, bad_request}
               end;
        _ -> {error, bad_request}
    end.
status_text(200) -> "OK"; status_text(400) -> "Bad Request";
status_text(401) -> "Unauthorized"; status_text(403) -> "Forbidden";
status_text(404) -> "Not Found"; status_text(413) -> "Payload Too Large";
status_text(409) -> "Conflict";
status_text(429) -> "Too Many Requests";
status_text(500) -> "Internal Server Error";
status_text(502) -> "Bad Gateway"; status_text(503) -> "Service Unavailable";
status_text(_) -> "Status".

json(Code, Map) -> {Code, <<"application/json">>, nestd_json:encode(Map)}.

route(<<"GET">>, Path0, Headers, Body) ->
    [Path | _] = binary:split(Path0, <<"?">>),
    case Path of
        <<"/health">> -> health_body();
        <<"/.well-known/nestd/health">> -> health_body();
        <<"/metrics">> ->
            case data_auth(<<"GET">>, Path0, [<<"metrics">>],
                           Headers, Body) of
                {error, Resp} -> Resp;
                ok -> metrics_body()
            end;
        _ -> route_general(<<"GET">>, Path0, Headers, Body)
    end;
route(Method, Path0, Headers, Body) -> route_general(Method, Path0, Headers, Body).
health_body() ->
    json(200, #{status => <<"ok">>, service => <<"nestd">>,
                version => list_to_binary(version()),
                node => nestd_auth:audience()}).
route_general(Method, Path0, Headers, Body) ->
    [Path | _] = binary:split(Path0, <<"?">>),
    Segs = segments(Path),
    case lists:any(fun bad_segment/1, Segs) of
        true -> json(400, #{error => <<"bad_key">>});
        false -> route_segs(Method, Path, Path0, Segs, Headers, Body)
    end.
bad_segment(S) ->
    Lower = string:lowercase(S),
    S =:= <<".">> orelse S =:= <<"..">> orelse
    binary:match(Lower, [<<"%2e">>, <<"%2f">>, <<"%5c">>,
                         <<"%00">>]) =/= nomatch orelse
    binary:match(S, <<"\\">>) =/= nomatch.
route_segs(Method, Path, Path0, Segs, Headers, Body) ->
    case Segs of
        [<<"assets">> | Rest] when Method =:= <<"GET">> ->
            AssetPath = iolist_to_binary(lists:join(<<"/">>, Rest)),
            case (catch nestd_assets:serve(AssetPath)) of
                {ok, CType, Bin} -> {200, CType, Bin};
                {error, traversal} -> json(403, #{error => <<"traversal">>});
                _ -> json(404, #{error => <<"not_found">>})
            end;
        [<<"operator">> | _] ->
            operator(Method, Path, Path0, Headers, Body);
        _ ->
            case data_auth(Method, Path0, Segs, Headers, Body) of
                {error, Resp} -> Resp;
                ok -> guarded_route(Method, Segs, Path0, Body)
            end
    end.
metrics_body() ->
    case nestd_features:check(telemetry) of
        {error, {feature_disabled, telemetry}} ->
            json(503, #{error => <<"feature_disabled">>,
                        feature => <<"telemetry">>});
        ok ->
            json(200, maps:merge(nestd_telemetry:snapshot(),
                                 #{observer => nestd_telemetry:observer_info()}))
    end.

%% Operator API: /operator/status (probe) and POST /operator/cli
%% {args:[...]} -> runs the CLI command inside the daemon
%% (v1.2.0 daemon-client mode). HMAC-signed when a secret is set.
%% Rate limit + backpressure wired into data routes (bug 9).
guarded_route(Method, Segs, Path0, Body) ->
    Key = {http, hd(Segs ++ [<<>>])},
    Rate = application:get_env(nestd, http_rate_per_sec, 1000),
    case (catch nestd_ratelimit:allow(Key, Rate * 2, Rate)) of
        {error, {rate_limited, _}} -> json(429, #{error => <<"rate_limited">>});
        _ ->
            Limit = application:get_env(nestd, http_max_inflight, 1000),
            case (catch nestd_backpressure:acquire(http, Limit)) of
                {error, {shed, _, _, _}} ->
                    json(503, #{error => <<"shed">>});
                _ ->
                    try route2(Method, Segs, Path0, Body)
                    catch throw:bad_json ->
                              json(400, #{error => <<"invalid_json">>});
                          error:{corrupt, _} ->
                              json(503, #{error => <<"store_unavailable">>});
                          error:{error, {corrupt, _}} ->
                              json(503, #{error => <<"store_unavailable">>});
                          _:_ ->
                              json(500, #{error => <<"internal">>})
                    after catch nestd_backpressure:release(http) end
            end
    end.
%% RBAC: valid credential below the route's required role is
%% 403 forbidden; missing/invalid credential is generic 401
%% (no oracle for which check failed). Path is the full
%% request target including the query string: HMAC clients
%% sign path+query, so a tampered query fails the signature.
data_auth(Method, Path, Segs, Headers, Body) ->
    case nestd_auth:data_auth_required() of
        false -> ok;
        true ->
            Required = nestd_auth:required_role(Method, Segs),
            case nestd_auth:role(Headers, Method, Path, Body) of
                {ok, Role} ->
                    case nestd_auth:role_at_least(Role, Required) of
                        true -> ok;
                        false -> {error, json(403,
                                              #{error => <<"forbidden">>,
                                                required_role =>
                                                    atom_to_binary(Required, utf8)})}
                    end;
                {error, _Reason} ->
                    {error, json(401, #{error => <<"unauthorized">>})}
            end
    end.
operator(Method, Path, Path0, Headers, Body) ->
    case nestd_auth:auth_required() of
        false -> operator_run(Method, Path, Body, admin);
        true ->
            case nestd_auth:role(Headers, Method, Path0, Body) of
                {ok, Role} ->
                    case nestd_auth:role_at_least(Role, operator) of
                        true -> operator_run(Method, Path, Body, Role);
                        false -> json(403, #{error => <<"forbidden">>,
                                             required_role => <<"operator">>})
                    end;
                {error, _} ->
                    %% Legacy operator-secret HMAC = admin.
                    Secret = nestd_auth:secret(),
                    Now = erlang:system_time(second),
                    case nestd_auth:verify(Secret, Method, Path0, Body,
                                           Headers, Now,
                                           nestd_auth:audience()) of
                        ok -> operator_run(Method, Path, Body, admin);
                        {error, _Reason} ->
                            json(401, #{error => <<"unauthorized">>})
                    end
            end
    end.

operator_run(<<"POST">>, <<"/operator/cli">>, Body, Role) ->
    %% Args must be all strings: silently dropping non-strings
    %% would dispatch a different command than the caller sent.
    Args = case (catch nestd_json:decode(Body)) of
               #{<<"args">> := List} when is_list(List),
                                          length(List) =< 64 ->
                   case lists:all(
                          fun(A) -> is_binary(A) andalso
                                    byte_size(A) =< 4096 end, List) of
                       true -> [binary_to_list(A) || A <- List];
                       false -> []
                   end;
               _ -> []
           end,
    case Args of
        [] -> json(400, #{ok => false, error => <<"bad_args">>});
        _ ->
            Required = nestd_auth:cli_required_role(Args),
            case nestd_auth:role_at_least(Role, Required) of
                false ->
                    json(403, #{ok => false, error => <<"forbidden">>,
                                required_role =>
                                    atom_to_binary(Required, utf8)});
                true ->
                    case nestd_cli:operator_dispatch(Args, Role) of
                        {ok, Out} -> json(200, #{ok => true, output => Out});
                        {error, Err} ->
                            json(200, #{ok => false, error => Err})
                    end
            end
    end;
operator_run(_Method, _Path, _Body, Role) ->
    json(200, #{operator => true, signed => true,
                role => atom_to_binary(Role, utf8)}).

route2(<<"POST">>, Segs, _Path0, Body) ->
    case Segs of
        [<<"cell">>, Class, Id, <<"message">>] ->
            Msg = msg_field(Body),
            case nestd_router:send(b2l(Class), b2l(Id), Msg) of
                {ok, State} ->
                    json(200, #{ok => true,
                                count => maps:get(count, State, 0)});
                {error, {owned_by, _, _}} ->
                    json(409, #{error => <<"owned_by_other_node">>});
                {error, _} -> json(503, #{error => <<"cell_unavailable">>})
            end;
        [<<"queue">>, Name, <<"push">>] ->
            case nestd_queue:push(b2l(Name), msg_field(Body)) of
                {ok, Id} -> json(200, #{ok => true, id => Id});
                {error, _} -> json(503, #{error => <<"queue_unavailable">>})
            end;
        [<<"queue">>, Name, <<"pull">>] ->
            case nestd_queue:pull(b2l(Name)) of
                empty -> json(200, #{empty => true});
                {ok, Id, Msg, Token} ->
                    json(200, #{id => Id, message => Msg,
                                delivery_token => Token});
                {error, _} -> json(503, #{error => <<"queue_unavailable">>})
            end;
        [<<"queue">>, Name, <<"ack">>] ->
            queue_ack_nack(ack, Name, Body);
        [<<"queue">>, Name, <<"nack">>] ->
            queue_ack_nack(nack, Name, Body);
        [<<"pubsub">>, Topic, <<"publish">>] ->
            case (catch nestd_pubsub:publish(b2l(Topic),
                                              msg_field(Body))) of
                {ok, N} -> json(200, #{ok => true, delivered => N});
                _ -> json(503, #{error => <<"pubsub_unavailable">>})
            end;
        [<<"rpc">>, Binding, Id] ->
            Rpc = fun() -> nestd_rpc:call(b2l(Binding), b2l(Id), msg_field(Body)) end,
            case (catch nestd_breaker:call({rpc, Binding}, Rpc)) of
                {error, {circuit_open, _}} ->
                    json(503, #{error => <<"circuit_open">>});
                {ok, State} -> json(200, #{ok => true,
                                           count => maps:get(count, State, 0)});
                _ -> json(502, #{error => <<"rpc_error">>})
            end;
        [<<"sql">>, Db, Table] ->
            Row = decode_json(Body),
            case nestd_sql:insert(b2l(Db), b2l(Table), Row) of
                {ok, N} -> json(200, #{ok => true, rows => N});
                {error, Reason} -> sql_error(Reason)
            end;
        _ -> json(404, #{error => <<"not_found">>})
    end;
route2(<<"GET">>, Segs, Path0, _) ->
    case Segs of
        [<<"cell">>, Class, Id, <<"state">>] ->
            case nestd_router:peek_state(b2l(Class), b2l(Id)) of
                not_found -> json(404, #{error => <<"cell_not_found">>});
                {error, _} ->
                    json(503, #{error => <<"store_unavailable">>});
                {ok, State} ->
                    case page_params(Path0) of
                        {error, bad_query} ->
                            json(400, #{error => <<"bad_query">>});
                        {ok, {Offset, Limit}} ->
                            Msgs = maps:get(messages, State, []),
                            Page = lists:sublist(
                                     lists:nthtail(
                                       min(Offset, length(Msgs)), Msgs),
                                     Limit),
                            json(200,
                                 #{count => maps:get(count, State, 0),
                                   messages => Page,
                                   total => length(Msgs),
                                   offset => Offset, limit => Limit})
                    end
            end;
        [<<"kv">>, Ns, Key] ->
            case nestd_kv:get(b2l(Ns), b2l(Key)) of
                {ok, V} -> json(200, #{value => V});
                not_found -> json(404, #{error => <<"not_found">>});
                {error, _} ->
                    json(503, #{error => <<"store_unavailable">>})
            end;
        [<<"sql">>, Db, Table] ->
            case nestd_sql:select(b2l(Db), b2l(Table)) of
                {ok, Rows} -> json(200, #{rows => Rows});
                {error, Reason} -> sql_error(Reason)
            end;
        [<<"fleet">>, <<"owner">>, Class, Id] ->
            case nestd_fleet:owner(b2l(Class), b2l(Id)) of
                {ok, Rec} ->
                    Node = case maps:get(node, Rec, <<>>) of
                               B when is_binary(B) -> B;
                               L when is_list(L) -> list_to_binary(L);
                               _ -> <<>>
                           end,
                    json(200, #{node => Node,
                                epoch => maps:get(epoch, Rec, 0)});
                not_found -> json(404, #{error => <<"not_found">>});
                {error, _} ->
                    json(503, #{error => <<"store_unavailable">>})
            end;
        [<<"deploy">>, <<"current">>] ->
            json(200, #{generation => nestd_deploy:current_generation()});
        _ -> json(404, #{error => <<"not_found">>})
    end;
route2(<<"PUT">>, [<<"kv">>, Ns, Key], _Path0, Body) ->
    case decode_json(Body) of
        M when is_map(M) ->
            %% Missing value is a client error, not a silent
            %% empty-string write.
            V = case maps:find(<<"value">>, M) of
                    {ok, Value} -> Value;
                    error -> throw(bad_json)
                end,
            case nestd_kv:put(b2l(Ns), b2l(Key), V) of
                ok -> json(200, #{ok => true});
                {error, _} ->
                    json(503, #{error => <<"store_unavailable">>})
            end;
        _ -> throw(bad_json)
    end;
route2(<<"DELETE">>, [<<"kv">>, Ns, Key], _Path0, _) ->
    case nestd_kv:delete(b2l(Ns), b2l(Key)) of
        ok -> json(200, #{ok => true});
        {error, _} -> json(503, #{error => <<"store_unavailable">>})
    end;
route2(_, _, _, _) -> json(404, #{error => <<"not_found">>}).

%% SQL reasons may be atoms or tuples; never crash formatting
%% one, never leak internals beyond the error name.
sql_error({corrupt, _}) ->
    json(503, #{error => <<"store_unavailable">>});
sql_error({store_write, _, _}) ->
    json(503, #{error => <<"store_unavailable">>});
sql_error({sql_log_write, _}) ->
    json(503, #{error => <<"store_unavailable">>});
sql_error(Reason) when is_atom(Reason) ->
    json(400, #{error => atom_to_binary(Reason, utf8)});
sql_error({Name, _}) when is_atom(Name) ->
    json(400, #{error => atom_to_binary(Name, utf8)});
sql_error({Name, _, _}) when is_atom(Name) ->
    json(400, #{error => atom_to_binary(Name, utf8)});
sql_error(_) -> json(400, #{error => <<"sql_error">>}).

msg_field(<<>>) -> throw(bad_json);
msg_field(Body) ->
    case decode_json(Body) of
        M when is_map(M) -> maps:get(<<"message">>, M, Body);
        _ -> throw(bad_json)
    end.
decode_json(Body) ->
    case (catch nestd_json:decode(Body)) of
        {'EXIT', _} -> throw(bad_json);
        V -> V
    end.
%% ack/nack need {id, delivery_token} from the pull response
%% ("token" accepted as alias). Missing token = 400, stale or
%% foreign token = 409, unknown id = 404; nothing changes on
%% any of those.
queue_ack_nack(Op, Name, Body) ->
    {Id, Token} = json_id_token(Body),
    case Token of
        none -> json(400, #{error => <<"delivery_token_required">>});
        _ ->
            Result = case Op of
                         ack -> nestd_queue:ack(b2l(Name), Id, Token);
                         nack -> nestd_queue:nack(b2l(Name), Id, Token)
                     end,
            case Result of
                ok -> json(200, #{ok => true});
                {error, unknown} ->
                    json(404, #{error => <<"unknown_id">>});
                {error, invalid_delivery_token} ->
                    json(409, #{error => <<"invalid_delivery_token">>});
                {error, _} ->
                    json(503, #{error => <<"queue_unavailable">>})
            end
    end.
json_id_token(Body) ->
    case decode_json(Body) of
        #{<<"id">> := Id} = M when is_integer(Id) ->
            Token = case M of
                        #{<<"delivery_token">> := T} when is_binary(T) -> T;
                        #{<<"token">> := T} when is_binary(T) -> T;
                        _ -> none
                    end,
            {Id, Token};
        _ -> throw(bad_json)
    end.
%% Strict paging: offset/limit, when present, must be canonical
%% decimal integers in range, at most once each. Anything else
%% is a 400, never a silent default/clamp (SEP-C). Unknown
%% query keys are ignored.
page_params(Path0) ->
    Query = case binary:split(Path0, <<"?">>) of
                [_, Q] -> Q; _ -> <<>> end,
    Pairs = [binary:split(P, <<"=">>) ||
             P <- binary:split(Query, <<"&">>, [global]), P =/= <<>>],
    case {page_param(Pairs, <<"offset">>, 0, 0, 10000000),
          page_param(Pairs, <<"limit">>, 100, 1, 1000)} of
        {{ok, Offset}, {ok, Limit}} -> {ok, {Offset, Limit}};
        _ -> {error, bad_query}
    end.
page_param(Pairs, Key, Default, Lo, Hi) ->
    case [V || [K, V] <- Pairs, K =:= Key] of
        [] -> {ok, Default};
        [V] ->
            case canonical_uint(V) of
                {ok, I} when I >= Lo, I =< Hi -> {ok, I};
                _ -> error
            end;
        _ -> error
    end.
canonical_uint(<<>>) -> error;
canonical_uint(V) when byte_size(V) > 10 -> error;
canonical_uint(V) ->
    case lists:all(fun(C) -> C >= $0 andalso C =< $9 end,
                   binary_to_list(V)) of
        false -> error;
        true ->
            I = binary_to_integer(V),
            case integer_to_binary(I) =:= V of
                true -> {ok, I};
                false -> error
            end
    end.
segments(Path) -> [S || S <- binary:split(Path, <<"/">>, [global]), S =/= <<>>].
b2l(B) -> binary_to_list(B).

handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.
terminate(_Reason, _S) ->
    persistent_term:erase({nestd_actual_port, http_port}), ok.

version() ->
    _ = application:load(nestd),
    case application:get_key(nestd, vsn) of
        {ok, Vsn} -> Vsn;
        undefined -> "unknown"
    end.
