%% HTTP/1.1 JSON API over gen_tcp.
%% Routes: /health /metrics /assets/* /cell/:c/:i/message|state
%% /kv/:ns/:key /queue/:name/push|pull /pubsub/:topic/publish
%% /rpc/:binding/:id /sql/:db/:table /fleet/owner/:c/:i
%% /deploy/current /operator/status (HMAC-signed if secret set)
-module(nestd_http).
-behaviour(gen_server).
-export([start_link/0, port/0, bind_ip/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
%% Env wins so CLI client commands (cell send/list/inspect, which
%% do not start the app) target the same port as the daemon.
port() ->
    case os:getenv("NESTD_HTTP_PORT") of
        false -> application:get_env(nestd, http_port, 8787);
        V -> list_to_integer(V)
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
    {ok, Listen} = gen_tcp:listen(port(), [binary, {active, false},
                                           {ip, bind_ip()},
                                           {reuseaddr, true}, {packet, raw}]),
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
    case recv_request(Sock, <<>>, Deadline) of
        {ok, Method, Path, Headers, Body} ->
            catch nestd_telemetry:inc(http_requests),
            {Code, CType, Resp} = route(Method, Path, Headers, Body),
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

%% Separate header cap (64 KiB) and body cap (max_body_bytes),
%% one total deadline for head+body (slow-loris bounded).
recv_request(Sock, Acc, Deadline) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Body] when byte_size(Head) =< 65536 ->
            case content_length(Head) of
                {error, bad_request} -> {error, bad_request};
                Len -> recv_body(Sock, Head, Body, Len, Deadline)
            end;
        [_Head, _Body] -> {error, bad_request};
        _ when byte_size(Acc) > 65536 -> {error, bad_request};
        _ -> recv_more(Sock, Acc, Deadline, header)
    end.
recv_body(Sock, Head, Body, Len, Deadline) ->
    MaxBody = application:get_env(nestd, max_body_bytes, 67108864),
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    if Len > MaxBody -> {error, body_too_large};
       length(Lines) > 101 -> {error, bad_request};
       true ->
           case byte_size(Body) >= Len of
               true ->
                   [Line | HeaderLines] = Lines,
                   case binary:split(Line, <<" ">>, [global]) of
                       [Method, Path, _Ver] when Method =/= <<>>, Path =/= <<>> ->
                           case lists:any(fun(L) -> byte_size(L) > 8192 end,
                                          HeaderLines) of
                               true -> {error, bad_request};
                               false -> {ok, Method, Path,
                                         parse_headers(HeaderLines),
                                         binary:part(Body, 0, Len)}
                           end;
                       _ -> {error, bad_request}
                   end;
               false ->
                   case recv_chunk(Sock, Deadline) of
                       {ok, Data} ->
                           recv_body(Sock, Head, <<Body/binary, Data/binary>>,
                                     Len, Deadline);
                       E -> E
                   end
           end
    end.
recv_more(Sock, Acc, Deadline, header) ->
    case recv_chunk(Sock, Deadline) of
        {ok, Data} -> recv_request(Sock, <<Acc/binary, Data/binary>>, Deadline);
        E -> E
    end.
recv_chunk(Sock, Deadline) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    case Remaining =< 0 of
        true -> {error, timeout};
        false -> gen_tcp:recv(Sock, 0, min(Remaining, 5000))
    end.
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
status_text(429) -> "Too Many Requests";
status_text(502) -> "Bad Gateway"; status_text(503) -> "Service Unavailable";
status_text(_) -> "Status".

json(Code, Map) -> {Code, <<"application/json">>, nestd_json:encode(Map)}.

route(<<"GET">>, Path0, Headers, Body) ->
    [Path | _] = binary:split(Path0, <<"?">>),
    case Path of
        <<"/health">> -> health_body();
        <<"/.well-known/nestd/health">> -> health_body();
        <<"/metrics">> ->
            case data_auth(<<"GET">>, <<"/metrics">>, Headers, Body) of
                {error, Resp} -> Resp;
                ok -> metrics_body()
            end;
        _ -> route_general(<<"GET">>, Path0, Headers, Body)
    end;
route(Method, Path0, Headers, Body) -> route_general(Method, Path0, Headers, Body).
health_body() ->
    json(200, #{status => <<"ok">>, service => <<"nestd">>,
                version => list_to_binary(version()),
                node => list_to_binary(nestd_fleet:node_id())}).
route_general(Method, Path0, Headers, Body) ->
    [Path | _] = binary:split(Path0, <<"?">>),
    Segs = segments(Path),
    case lists:any(fun bad_segment/1, Segs) of
        true -> json(400, #{error => <<"bad_key">>});
        false -> route_segs(Method, Path, Path0, Segs, Headers, Body)
    end.
bad_segment(S) ->
    S =:= <<".">> orelse S =:= <<"..">> orelse
    binary:match(string:lowercase(S), <<"%2e">>) =/= nomatch orelse
    binary:match(S, <<"\\">>) =/= nomatch.
route_segs(Method, Path, Path0, Segs, Headers, Body) ->
    case Segs of
        [<<"assets">> | Rest] when Method =:= <<"GET">> ->
            AssetPath = iolist_to_binary(lists:join(<<"/">>, Rest)),
            case nestd_assets:serve(AssetPath) of
                {ok, CType, Bin} -> {200, CType, Bin};
                {error, traversal} -> json(403, #{error => <<"traversal">>});
                {error, not_found} -> json(404, #{error => <<"not_found">>})
            end;
        [<<"operator">> | _] -> operator(Method, Path, Headers, Body);
        _ ->
            case data_auth(Method, Path, Headers, Body) of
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
                              json(400, #{error => <<"invalid_json">>})
                    after catch nestd_backpressure:release(http) end
            end
    end.
data_auth(Method, Path, Headers, Body) ->
    case nestd_auth:data_auth_required() of
        false -> ok;
        true ->
            case nestd_auth:authorized(Headers, Method, Path, Body) of
                ok -> ok;
                {error, _Reason} ->
                    %% Generic 401: no oracle for which check failed.
                    {error, json(401, #{error => <<"unauthorized">>})}
            end
    end.
operator(Method, Path, Headers, Body) ->
    case nestd_auth:auth_required() of
        false -> operator_run(Method, Path, Body, false);
        true ->
            Secret = nestd_auth:secret(),
            Now = erlang:system_time(second),
            case nestd_auth:verify(Secret, Method, Path, Body, Headers, Now) of
                ok -> operator_run(Method, Path, Body, true);
                {error, _Reason} ->
                    json(401, #{error => <<"unauthorized">>})
            end
    end.

operator_run(<<"POST">>, <<"/operator/cli">>, Body, _Signed) ->
    Args = case (catch nestd_json:decode(Body)) of
               #{<<"args">> := List} when is_list(List) ->
                   [binary_to_list(A) || A <- List, is_binary(A)];
               _ -> []
           end,
    case Args of
        [] -> json(400, #{ok => false, error => <<"bad_args">>});
        _ ->
            case nestd_cli:operator_dispatch(Args) of
                {ok, Out} -> json(200, #{ok => true, output => Out});
                {error, Err} -> json(200, #{ok => false, error => Err})
            end
    end;
operator_run(_Method, _Path, _Body, Signed) ->
    json(200, #{operator => true, signed => Signed}).

route2(<<"POST">>, Segs, _Path0, Body) ->
    case Segs of
        [<<"cell">>, Class, Id, <<"message">>] ->
            Msg = msg_field(Body),
            case nestd_router:send(b2l(Class), b2l(Id), Msg) of
                {ok, State} ->
                    json(200, #{ok => true,
                                count => maps:get(count, State)});
                {error, {owned_by, _, _}} ->
                    json(409, #{error => <<"owned_by_other_node">>});
                {error, _} -> json(503, #{error => <<"cell_unavailable">>})
            end;
        [<<"queue">>, Name, <<"push">>] ->
            {ok, Id} = nestd_queue:push(b2l(Name), msg_field(Body)),
            json(200, #{ok => true, id => Id});
        [<<"queue">>, Name, <<"pull">>] ->
            case nestd_queue:pull(b2l(Name)) of
                empty -> json(200, #{empty => true});
                {ok, Id, Msg} -> json(200, #{id => Id, message => Msg})
            end;
        [<<"queue">>, Name, <<"ack">>] ->
            Id = json_id(Body),
            case nestd_queue:ack(b2l(Name), Id) of
                ok -> json(200, #{ok => true});
                {error, unknown} -> json(404, #{error => <<"unknown_id">>})
            end;
        [<<"queue">>, Name, <<"nack">>] ->
            Id = json_id(Body),
            case nestd_queue:nack(b2l(Name), Id) of
                ok -> json(200, #{ok => true});
                {error, unknown} -> json(404, #{error => <<"unknown_id">>})
            end;
        [<<"pubsub">>, Topic, <<"publish">>] ->
            {ok, N} = nestd_pubsub:publish(b2l(Topic), msg_field(Body)),
            json(200, #{ok => true, delivered => N});
        [<<"rpc">>, Binding, Id] ->
            Rpc = fun() -> nestd_rpc:call(b2l(Binding), b2l(Id), msg_field(Body)) end,
            case (catch nestd_breaker:call({rpc, Binding}, Rpc)) of
                {error, {circuit_open, _}} ->
                    json(503, #{error => <<"circuit_open">>});
                {ok, State} -> json(200, #{ok => true,
                                           count => maps:get(count, State)});
                {error, Reason} ->
                    json(502, #{error => iolist_to_binary(
                                  io_lib:format("~p", [Reason]))})
            end;
        [<<"sql">>, Db, Table] ->
            Row = decode_json(Body),
            case nestd_sql:insert(b2l(Db), b2l(Table), Row) of
                {ok, N} -> json(200, #{ok => true, rows => N});
                {error, Reason} ->
                    json(400, #{error => atom_to_binary(Reason, utf8)})
            end;
        _ -> json(404, #{error => <<"not_found">>})
    end;
route2(<<"GET">>, Segs, Path0, _) ->
    case Segs of
        [<<"cell">>, Class, Id, <<"state">>] ->
            case nestd_router:peek_state(b2l(Class), b2l(Id)) of
                not_found -> json(404, #{error => <<"cell_not_found">>});
                {ok, State} ->
                    Msgs = maps:get(messages, State, []),
                    {Offset, Limit} = page_params(Path0),
                    Page = lists:sublist(
                             lists:nthtail(min(Offset, length(Msgs)), Msgs),
                             Limit),
                    json(200, #{count => maps:get(count, State),
                                messages => Page,
                                total => length(Msgs),
                                offset => Offset, limit => Limit})
            end;
        [<<"kv">>, Ns, Key] ->
            case nestd_kv:get(b2l(Ns), b2l(Key)) of
                {ok, V} -> json(200, #{value => V});
                not_found -> json(404, #{error => <<"not_found">>})
            end;
        [<<"sql">>, Db, Table] ->
            case nestd_sql:select(b2l(Db), b2l(Table)) of
                {ok, Rows} -> json(200, #{rows => Rows});
                {error, Reason} ->
                    json(400, #{error => atom_to_binary(Reason, utf8)})
            end;
        [<<"fleet">>, <<"owner">>, Class, Id] ->
            case nestd_fleet:owner(b2l(Class), b2l(Id)) of
                {ok, Rec} -> json(200, #{node => list_to_binary(maps:get(node, Rec)),
                                         epoch => maps:get(epoch, Rec)});
                not_found -> json(404, #{error => <<"not_found">>})
            end;
        [<<"deploy">>, <<"current">>] ->
            json(200, #{generation => nestd_deploy:current_generation()});
        _ -> json(404, #{error => <<"not_found">>})
    end;
route2(<<"PUT">>, [<<"kv">>, Ns, Key], _Path0, Body) ->
    V = maps:get(<<"value">>, decode_json(Body), <<>>),
    ok = nestd_kv:put(b2l(Ns), b2l(Key), V),
    json(200, #{ok => true});
route2(<<"DELETE">>, [<<"kv">>, Ns, Key], _Path0, _) ->
    nestd_kv:delete(b2l(Ns), b2l(Key)), json(200, #{ok => true});
route2(_, _, _, _) -> json(404, #{error => <<"not_found">>}).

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
json_id(Body) ->
    case decode_json(Body) of
        #{<<"id">> := Id} when is_integer(Id) -> Id;
        _ -> throw(bad_json)
    end.
page_params(Path0) ->
    Query = case binary:split(Path0, <<"?">>) of
                [_, Q] -> Q; _ -> <<>> end,
    Pairs = [binary:split(P, <<"=">>) ||
             P <- binary:split(Query, <<"&">>, [global]), P =/= <<>>],
    Get = fun(K, Def) ->
              case [V || [Kk, V] <- Pairs, Kk =:= K] of
                  [V | _] -> case (catch binary_to_integer(V)) of
                                 I when is_integer(I), I >= 0 -> I;
                                 _ -> Def end;
                  [] -> Def end end,
    {Get(<<"offset">>, 0), min(Get(<<"limit">>, 100), 1000)}.
segments(Path) -> [S || S <- binary:split(Path, <<"/">>, [global]), S =/= <<>>].
b2l(B) -> binary_to_list(B).

handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.

version() ->
    _ = application:load(nestd),
    case application:get_key(nestd, vsn) of
        {ok, Vsn} -> Vsn;
        undefined -> "unknown"
    end.
