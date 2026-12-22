%% HTTP/1.1 JSON API over gen_tcp.
%% Routes: /health /metrics /assets/* /cell/:c/:i/message|state
%% /kv/:ns/:key /queue/:name/push|pull /pubsub/:topic/publish
%% /rpc/:binding/:id /sql/:db/:table /fleet/owner/:c/:i
%% /deploy/current /operator/status (HMAC-signed if secret set)
-module(nestd_http).
-behaviour(gen_server).
-export([start_link/0, port/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
%% Env wins so CLI client commands (cell send/list/inspect, which
%% do not start the app) target the same port as the daemon.
port() ->
    case os:getenv("NESTD_HTTP_PORT") of
        false -> application:get_env(nestd, http_port, 8787);
        V -> list_to_integer(V)
    end.

init([]) ->
    {ok, Listen} = gen_tcp:listen(port(), [binary, {active, false},
                                           {reuseaddr, true}, {packet, raw}]),
    spawn_link(fun() -> accept(Listen) end),
    {ok, Listen}.

accept(Listen) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} -> spawn(fun() -> handle_conn(Sock) end), accept(Listen);
        {error, _} -> ok
    end.

handle_conn(Sock) ->
    case recv_request(Sock, <<>>) of
        {ok, Method, Path, Headers, Body} ->
            catch nestd_telemetry:inc(http_requests),
            {Code, CType, Resp} = route(Method, Path, Headers, Body),
            gen_tcp:send(Sock, ["HTTP/1.1 ", integer_to_binary(Code),
                                " OK\r\nContent-Type: ", CType,
                                "\r\nContent-Length: ",
                                integer_to_binary(byte_size(Resp)),
                                "\r\nConnection: close\r\n\r\n", Resp]);
        {error, body_too_large} ->
            gen_tcp:send(Sock, "HTTP/1.1 413 Payload Too Large\r\n"
                               "Content-Length: 0\r\nConnection: close\r\n\r\n");
        _ -> ok
    end,
    gen_tcp:close(Sock).

recv_request(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Body] ->
            Len = content_length(Head),
            MaxBody = application:get_env(nestd, max_body_bytes, 67108864),
            case Len > MaxBody of
                true -> {error, body_too_large};
                false ->
            case byte_size(Body) >= Len of
                true ->
                    [Line | HeaderLines] = binary:split(Head, <<"\r\n">>, [global]),
                    [Method, Path, _] = binary:split(Line, <<" ">>, [global]),
                    {ok, Method, Path, parse_headers(HeaderLines),
                     binary:part(Body, 0, Len)};
                false -> recv_more(Sock, Acc)
            end
            end;
        _ -> recv_more(Sock, Acc)
    end.
recv_more(Sock, Acc) ->
    case gen_tcp:recv(Sock, 0, 5000) of
        {ok, Data} -> recv_request(Sock, <<Acc/binary, Data/binary>>);
        E -> E
    end.
parse_headers(Lines) ->
    maps:from_list([{string:lowercase(string:trim(K)), string:trim(V)}
                    || L <- Lines, [K, V] <- [binary:split(L, <<":">>)]]).
content_length(Head) ->
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    case [L || L <- Lines, binary:match(string:lowercase(L),
                                        <<"content-length:">>) =/= nomatch] of
        [L | _] -> [_, V] = binary:split(L, <<":">>),
                   binary_to_integer(string:trim(V));
        [] -> 0
    end.

json(Code, Map) -> {Code, <<"application/json">>, nestd_json:encode(Map)}.

route(<<"GET">>, Path, _, _) when Path =:= <<"/health">>;
                                   Path =:= <<"/.well-known/nestd/health">> ->
    json(200, #{status => <<"ok">>, service => <<"nestd">>,
                version => <<"1.1.0">>,
                node => list_to_binary(nestd_fleet:node_id())});
route(<<"GET">>, <<"/metrics">>, _, _) ->
    case nestd_features:check(telemetry) of
        {error, {feature_disabled, telemetry}} ->
            json(503, #{error => <<"feature_disabled">>,
                        feature => <<"telemetry">>});
        ok ->
            json(200, maps:merge(nestd_telemetry:snapshot(),
                                 #{observer => nestd_telemetry:observer_info()}))
    end;
route(Method, Path, Headers, Body) ->
    Segs = segments(Path),
    case Segs of
        [<<"assets">> | Rest] when Method =:= <<"GET">> ->
            AssetPath = iolist_to_binary(lists:join(<<"/">>, Rest)),
            case nestd_assets:serve(AssetPath) of
                {ok, CType, Bin} -> {200, CType, Bin};
                {error, traversal} -> json(403, #{error => <<"traversal">>});
                {error, not_found} -> json(404, #{error => <<"not_found">>})
            end;
        [<<"operator">> | _] -> operator(Method, Path, Headers, Body);
        _ -> route2(Method, Segs, Body)
    end.

%% Operator API: /operator/status (probe) and POST /operator/cli
%% {args:[...]} -> runs the CLI command inside the daemon
%% (v1.1.0 daemon-client mode). HMAC-signed when a secret is set.
operator(Method, Path, Headers, Body) ->
    case nestd_auth:secret() of
        none -> operator_run(Method, Path, Body, false);
        Secret ->
            Now = erlang:system_time(second),
            case nestd_auth:verify(Secret, Method, Path, Body, Headers, Now) of
                ok -> operator_run(Method, Path, Body, true);
                {error, Reason} ->
                    json(401, #{error => atom_to_binary(Reason, utf8)})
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

route2(<<"POST">>, Segs, Body) ->
    case Segs of
        [<<"cell">>, Class, Id, <<"message">>] ->
            Msg = msg_field(Body),
            {ok, State} = nestd_router:send(b2l(Class), b2l(Id), Msg),
            json(200, #{ok => true, count => maps:get(count, State)});
        [<<"queue">>, Name, <<"push">>] ->
            {ok, Id} = nestd_queue:push(b2l(Name), msg_field(Body)),
            json(200, #{ok => true, id => Id});
        [<<"queue">>, Name, <<"pull">>] ->
            case nestd_queue:pull(b2l(Name)) of
                empty -> json(200, #{empty => true});
                {ok, Id, Msg} -> json(200, #{id => Id, message => Msg})
            end;
        [<<"pubsub">>, Topic, <<"publish">>] ->
            {ok, N} = nestd_pubsub:publish(b2l(Topic), msg_field(Body)),
            json(200, #{ok => true, delivered => N});
        [<<"rpc">>, Binding, Id] ->
            case nestd_rpc:call(b2l(Binding), b2l(Id), msg_field(Body)) of
                {ok, State} -> json(200, #{ok => true,
                                           count => maps:get(count, State)});
                {error, Reason} ->
                    json(502, #{error => iolist_to_binary(
                                  io_lib:format("~p", [Reason]))})
            end;
        [<<"sql">>, Db, Table] ->
            Row = nestd_json:decode(Body),
            case nestd_sql:insert(b2l(Db), b2l(Table), Row) of
                {ok, N} -> json(200, #{ok => true, rows => N});
                {error, Reason} ->
                    json(400, #{error => atom_to_binary(Reason, utf8)})
            end;
        _ -> json(404, #{error => <<"not_found">>})
    end;
route2(<<"GET">>, Segs, _) ->
    case Segs of
        [<<"cell">>, Class, Id, <<"state">>] ->
            {ok, State} = nestd_router:get_state(b2l(Class), b2l(Id)),
            json(200, #{count => maps:get(count, State),
                        messages => maps:get(messages, State)});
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
route2(<<"PUT">>, [<<"kv">>, Ns, Key], Body) ->
    V = maps:get(<<"value">>, nestd_json:decode(Body), <<>>),
    ok = nestd_kv:put(b2l(Ns), b2l(Key), V),
    json(200, #{ok => true});
route2(<<"DELETE">>, [<<"kv">>, Ns, Key], _) ->
    nestd_kv:delete(b2l(Ns), b2l(Key)), json(200, #{ok => true});
route2(_, _, _) -> json(404, #{error => <<"not_found">>}).

msg_field(<<>>) -> <<>>;
msg_field(Body) -> maps:get(<<"message">>, nestd_json:decode(Body), Body).
segments(Path) -> [S || S <- binary:split(Path, <<"/">>, [global]), S =/= <<>>].
b2l(B) -> binary_to_list(B).

handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.
