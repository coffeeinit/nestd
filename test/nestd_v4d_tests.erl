%% v0.4 slice E: Docker Engine API client against a fake daemon on a
%% real unix socket. The fake implements the endpoints the client
%% uses (ping/version, pull stream, images, containers, logs frames,
%% exec hijack, archive tar, wait, stats, networks), records every
%% request so tests can assert paths/bodies, and replies chunked or
%% 101 where the real daemon does. No docker binary needed.
-module(nestd_v4d_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertMatch(P,A), (fun() -> case (A) of P -> ok; Other -> error({assertMatch, ?LINE, Other}) end end)()).

run() ->
    {Server, SockPath} = start_fake(),
    put(fake_server, element(2, Server)),
    put(fake_sock, SockPath),
    Tests = [absent_socket_typed_error, socket_path_config,
             ping_version, image_pull_stream, image_pull_stream_error,
             container_create_body, start_stop_kill_remove,
             logs_demux_chunked, exec_echo_hijack, archive_roundtrip,
             wait_and_stats, network_fence, demux_and_build_pure,
             docker_api_error_typed, container_backend_docker_fake],
    Results = [begin io:format("test ~p ... ", [T]),
        try ?MODULE:T(), io:format("ok~n"), ok
        catch C:R:St -> io:format("FAIL ~p:~p ~p~n", [C, R, St]), fail end
        end || T <- Tests],
    stop_fake(Server, SockPath),
    case lists:member(fail, Results) of
        true -> {error, failures};
        false -> io:format("all ~p v4d tests passed~n", [length(Tests)]),
                 ok
    end.

opts() -> #{socket => get(fake_sock)}.

requests() ->
    Server = get(fake_server),
    Server ! {get_requests, self()},
    receive {requests, Rs} -> Rs after 5000 -> error(no_requests) end.

last_request(Method, PathPrefix) ->
    Matches = [R || R = {M, P, _H, _B} <- requests(),
                    M =:= Method,
                    lists:prefix(PathPrefix, P)],
    case Matches of
        [] -> error({no_request, Method, PathPrefix});
        _ -> lists:last(Matches)
    end.

%% ---------- tests ----------

absent_socket_typed_error() ->
    Missing = "/tmp/nestd-v4d-absent-" ++ os:getpid() ++ ".sock",
    file:delete(Missing),
    ?assertMatch({error, {docker_unavailable, {Missing, enoent}}},
                 nestd_docker:ping(#{socket => Missing})),
    ?assertMatch({error, {docker_unavailable, _}},
                 nestd_docker:container_create(
                   #{image => <<"alpine">>}, #{socket => Missing})),
    ?assertEqual(false, nestd_docker:available(#{socket => Missing})),
    ?assertEqual(true, nestd_docker:available(opts())).

socket_path_config() ->
    ?assertEqual("/x/docker.sock",
                 nestd_docker:socket_path(#{socket => "/x/docker.sock"})),
    application:set_env(nestd, docker_socket, "/cfg/docker.sock"),
    ?assertEqual("/cfg/docker.sock", nestd_docker:default_socket()),
    application:unset_env(nestd, docker_socket),
    application:set_env(nestd, podman_socket, "/cfg/podman.sock"),
    ?assertEqual("/cfg/podman.sock",
                 nestd_docker:socket_path(#{runtime => podman})),
    application:unset_env(nestd, podman_socket),
    os:putenv("XDG_RUNTIME_DIR", "/run/user/1000"),
    ?assertEqual("/run/user/1000/podman/podman.sock",
                 nestd_docker:socket_path(#{runtime => podman})),
    os:unsetenv("XDG_RUNTIME_DIR"),
    os:putenv("DOCKER_HOST", "unix:///env/docker.sock"),
    ?assertEqual("/env/docker.sock", nestd_docker:default_socket()),
    os:unsetenv("DOCKER_HOST"),
    ?assertEqual("/var/run/docker.sock", nestd_docker:default_socket()).

ping_version() ->
    ?assertEqual({ok, <<"OK">>}, nestd_docker:ping(opts())),
    {ok, Version} = nestd_docker:version(opts()),
    ?assertEqual(<<"24.0.0-fake">>, maps:get(<<"Version">>, Version)),
    ?assertEqual(<<"1.43">>, maps:get(<<"ApiVersion">>, Version)).

image_pull_stream() ->
    {ok, Events} = nestd_docker:image_pull(<<"alpine:latest">>, opts()),
    ?assertEqual(3, length(Events)),
    ?assertEqual(<<"Pulling from library/alpine">>,
                 maps:get(<<"status">>, hd(Events))),
    {post, Path, _H, _B} = last_request(post, "/images/create"),
    ?assertEqual("/images/create?fromImage=alpine&tag=latest", Path),
    %% registry port in name must not be mistaken for a tag
    {ok, _} = nestd_docker:image_pull("localhost:5000/app", "v2", opts()),
    {post, Path2, _H2, _B2} = last_request(post, "/images/create"),
    ?assertEqual("/images/create?fromImage=localhost%3A5000%2Fapp&tag=v2",
                 Path2),
    {ok, Images} = nestd_docker:image_list(opts()),
    ?assertEqual(2, length(Images)),
    {ok, Info} = nestd_docker:image_inspect(<<"alpine:latest">>, opts()),
    ?assertEqual(<<"sha256:fakealpine">>, maps:get(<<"Id">>, Info)).

image_pull_stream_error() ->
    ?assertMatch({error, {docker_pull_failed, _}},
                 nestd_docker:image_pull(<<"missing:latest">>, opts())).

container_create_body() ->
    Config = #{name => <<"nest1">>, image => <<"alpine:latest">>,
               cmd => [<<"sleep">>, <<"60">>],
               env => #{<<"MODE">> => <<"test">>, <<"N">> => <<"1">>},
               labels => #{<<"app">> => <<"nestd">>},
               ports => [{18080, 8080}, {5353, 53, udp}],
               network_mode => <<"nestd-fence">>,
               networks => [<<"nestd-fence">>],
               working_dir => <<"/work">>,
               memory_bytes => 268435456, cpus => 0.5,
               read_only_rootfs => true, cap_drop => [<<"ALL">>],
               restart => <<"unless-stopped">>},
    {ok, #{id := Id, warnings := []}} =
        nestd_docker:container_create(Config, opts()),
    ?assertEqual(<<"cid1">>, Id),
    {post, Path, Headers, Body} =
        last_request(post, "/containers/create"),
    ?assertEqual("/containers/create?name=nest1", Path),
    ?assertEqual(<<"application/json">>,
                 maps:get(<<"content-type">>, Headers)),
    Sent = nestd_json:decode(Body),
    ?assertEqual(<<"alpine:latest">>, maps:get(<<"Image">>, Sent)),
    ?assertEqual([<<"sleep">>, <<"60">>], maps:get(<<"Cmd">>, Sent)),
    ?assert(lists:member(<<"MODE=test">>, maps:get(<<"Env">>, Sent))),
    ?assertEqual(#{<<"app">> => <<"nestd">>},
                 maps:get(<<"Labels">>, Sent)),
    ?assertEqual(#{<<"8080/tcp">> => #{}, <<"53/udp">> => #{}},
                 maps:get(<<"ExposedPorts">>, Sent)),
    Host = maps:get(<<"HostConfig">>, Sent),
    ?assertEqual(#{<<"8080/tcp">> => [#{<<"HostPort">> => <<"18080">>,
                                        <<"HostIp">> => <<"127.0.0.1">>}],
                   <<"53/udp">> => [#{<<"HostPort">> => <<"5353">>,
                                      <<"HostIp">> => <<"127.0.0.1">>}]},
                 maps:get(<<"PortBindings">>, Host)),
    ?assertEqual(<<"nestd-fence">>, maps:get(<<"NetworkMode">>, Host)),
    ?assertEqual(268435456, maps:get(<<"Memory">>, Host)),
    ?assertEqual(500000000, maps:get(<<"NanoCpus">>, Host)),
    ?assertEqual(true, maps:get(<<"ReadonlyRootfs">>, Host)),
    ?assertEqual([<<"ALL">>], maps:get(<<"CapDrop">>, Host)),
    ?assertEqual(#{<<"Name">> => <<"unless-stopped">>},
                 maps:get(<<"RestartPolicy">>, Host)),
    %% privileged never sent unless explicitly requested
    ?assertEqual(false, maps:is_key(<<"Privileged">>, Host)),
    Networking = maps:get(<<"NetworkingConfig">>, Sent),
    ?assertEqual(#{<<"nestd-fence">> => #{}},
                 maps:get(<<"EndpointsConfig">>, Networking)),
    {ok, Info} = nestd_docker:container_inspect(Id, opts()),
    ?assertEqual(<<"/nest1">>, maps:get(<<"Name">>, Info)),
    {ok, Listed} = nestd_docker:container_list(#{all => true,
                                                   socket => get(fake_sock)}),
    ?assert(lists:any(fun(C) -> maps:get(<<"Id">>, C) =:= Id end, Listed)).

start_stop_kill_remove() ->
    {ok, #{id := Id}} = nestd_docker:container_create(
                          #{name => <<"life1">>, image => <<"alpine">>,
                            cmd => <<"sleep 60">>}, opts()),
    ?assertEqual(ok, nestd_docker:container_start(Id, opts())),
    ?assertEqual({ok, already}, nestd_docker:container_start(Id, opts())),
    {ok, Info} = nestd_docker:container_inspect(Id, opts()),
    ?assertEqual(true, maps:get(<<"Running">>,
                                maps:get(<<"State">>, Info))),
    ?assertEqual(ok, nestd_docker:container_stop(
                       Id, (opts())#{stop_timeout => 3})),
    {post, StopPath, _H, _B} =
        last_request(post, "/containers/" ++ binary_to_list(Id) ++ "/stop"),
    ?assert(lists:suffix("?t=3", StopPath)),
    ?assertEqual(ok, nestd_docker:container_kill(
                       Id, (opts())#{signal => <<"SIGTERM">>})),
    ?assertEqual(ok, nestd_docker:container_remove(
                       Id, (opts())#{force => true, volumes => true})),
    {delete, DelPath, _H2, _B2} =
        last_request(delete, "/containers/" ++ binary_to_list(Id)),
    ?assert(string:find(DelPath, "force=1") =/= nomatch),
    ?assertMatch({error, {docker_api, 404, _}},
                 nestd_docker:container_inspect(Id, opts())).

logs_demux_chunked() ->
    {ok, #{id := Id}} = nestd_docker:container_create(
                          #{name => <<"log1">>, image => <<"alpine">>},
                          opts()),
    ok = nestd_docker:container_start(Id, opts()),
    {ok, Logs} = nestd_docker:container_logs(
                   Id, (opts())#{tail => 100}),
    ?assertEqual(<<"hello logs\n">>, maps:get(stdout, Logs)),
    ?assertEqual(<<"warn logs\n">>, maps:get(stderr, Logs)),
    {get, Path, _H, _B} =
        last_request(get, "/containers/" ++ binary_to_list(Id) ++ "/logs"),
    ?assert(string:find(Path, "stdout=1") =/= nomatch),
    ?assert(string:find(Path, "tail=100") =/= nomatch).

exec_echo_hijack() ->
    {ok, #{id := Id}} = nestd_docker:container_create(
                          #{name => <<"exec1">>, image => <<"alpine">>},
                          opts()),
    ok = nestd_docker:container_start(Id, opts()),
    {ok, Result} = nestd_docker:exec(
                     Id, [<<"echo">>, <<"hello exec">>], opts()),
    ?assertEqual(0, maps:get(exit_code, Result)),
    ?assertEqual(<<"hello exec\n">>, maps:get(stdout, Result)),
    ?assertEqual(<<>>, maps:get(stderr, Result)),
    {post, _P, _H, Body} =
        last_request(post, "/containers/" ++ binary_to_list(Id) ++ "/exec"),
    Sent = nestd_json:decode(Body),
    ?assertEqual([<<"echo">>, <<"hello exec">>],
                 maps:get(<<"Cmd">>, Sent)),
    ?assertEqual(true, maps:get(<<"AttachStdout">>, Sent)),
    {post, StartPath, _H2, StartBody} = last_request(post, "/exec/"),
    ?assert(lists:suffix("/start", StartPath)),
    ?assertEqual(false, maps:get(<<"Detach">>,
                                 nestd_json:decode(StartBody))),
    %% shell-string form
    {ok, Result2} = nestd_docker:exec(Id, <<"echo hi">>, opts()),
    ?assertEqual(<<"hi\n">>, maps:get(stdout, Result2)).

archive_roundtrip() ->
    {ok, #{id := Id}} = nestd_docker:container_create(
                          #{name => <<"arc1">>, image => <<"alpine">>},
                          opts()),
    Files = [{"hello.txt", <<"hello archive\n">>},
             {"dir/nested.txt", <<"nested\n">>}],
    ?assertEqual(ok, nestd_docker:archive_put(Id, "/tmp", Files, opts())),
    {put, PutPath, Headers, TarBody} =
        last_request(put, "/containers/" ++ binary_to_list(Id) ++ "/archive"),
    ?assert(string:find(PutPath, "path=%2Ftmp") =/= nomatch),
    ?assertEqual(<<"application/x-tar">>,
                 maps:get(<<"content-type">>, Headers)),
    {ok, SentFiles} = nestd_docker:tar_extract(TarBody),
    ?assertEqual(lists:sort(Files), lists:sort(SentFiles)),
    {ok, Got} = nestd_docker:archive_get(Id, "/tmp", opts()),
    ?assertEqual(lists:sort(Files), lists:sort(Got)),
    {ok, RawTar} = nestd_docker:archive_get_tar(Id, "/tmp", opts()),
    ?assertEqual(TarBody, RawTar).

wait_and_stats() ->
    {ok, #{id := Id}} = nestd_docker:container_create(
                          #{name => <<"wait1">>, image => <<"alpine">>},
                          opts()),
    ok = nestd_docker:container_start(Id, opts()),
    ?assertEqual({ok, 0}, nestd_docker:container_wait(Id, opts())),
    {ok, Stats} = nestd_docker:container_stats(Id, opts()),
    ?assertEqual(Id, maps:get(<<"id">>, Stats)),
    ?assert(maps:is_key(<<"cpu_stats">>, Stats)),
    ?assert(maps:is_key(<<"memory_stats">>, Stats)),
    {get, Path, _H, _B} =
        last_request(get, "/containers/" ++ binary_to_list(Id) ++ "/stats"),
    ?assert(lists:suffix("?stream=false", Path)).

network_fence() ->
    %% pure validation
    ?assertMatch({error, {invalid_fence, internal_with_internet}},
                 nestd_docker:fence_config(
                   #{internal => true, enable_internet => true})),
    ?assertMatch({error, {private_range_denied, _}},
                 nestd_docker:fence_config(
                   #{allow => [<<"169.254.169.254:80">>]})),
    ?assertMatch({error, {private_range_denied, _}},
                 nestd_docker:fence_config(
                   #{allow => [<<"10.0.0.5:443">>]})),
    ?assertMatch({error, {invalid_fence, subnet_not_private}},
                 nestd_docker:fence_config(#{subnet => <<"8.8.0.0/16">>})),
    {ok, Fence} = nestd_docker:fence_config(
                    #{name => <<"nestd-fence">>, internal => true,
                      subnet => <<"172.30.0.0/16">>,
                      allow => [<<"pypi.org:443">>]}),
    ?assertEqual(#{network_mode => <<"nestd-fence">>,
                   networks => [<<"nestd-fence">>]},
                 maps:get(container_network, Fence)),
    %% create against fake, then idempotent re-create (409 path)
    {ok, Created} = nestd_docker:create_fence(
                      #{name => <<"nestd-fence">>, internal => true,
                        subnet => <<"172.30.0.0/16">>}, opts()),
    ?assertEqual(false, maps:get(existing, Created)),
    NetId = maps:get(network_id, Created),
    {post, _P, _H, Body} = last_request(post, "/networks/create"),
    Sent = nestd_json:decode(Body),
    ?assertEqual(<<"nestd-fence">>, maps:get(<<"Name">>, Sent)),
    ?assertEqual(true, maps:get(<<"Internal">>, Sent)),
    ?assertEqual(<<"bridge">>, maps:get(<<"Driver">>, Sent)),
    [IpamCfg] = maps:get(<<"Config">>, maps:get(<<"IPAM">>, Sent)),
    ?assertEqual(<<"172.30.0.0/16">>, maps:get(<<"Subnet">>, IpamCfg)),
    {ok, Again} = nestd_docker:create_fence(
                    #{name => <<"nestd-fence">>, internal => true},
                    opts()),
    ?assertEqual(true, maps:get(existing, Again)),
    ?assertEqual(NetId, maps:get(network_id, Again)),
    {ok, Nets} = nestd_docker:network_list(opts()),
    ?assert(lists:any(fun(N) -> maps:get(<<"Id">>, N) =:= NetId end, Nets)),
    {ok, NetInfo} = nestd_docker:network_inspect(<<"nestd-fence">>,
                                                   opts()),
    ?assertEqual(true, maps:get(<<"Internal">>, NetInfo)),
    {ok, #{id := CId}} = nestd_docker:container_create(
                           #{name => <<"net1">>, image => <<"alpine">>},
                           opts()),
    ?assertEqual(ok, nestd_docker:network_connect(
                       <<"nestd-fence">>, CId, opts())),
    ?assertEqual(ok, nestd_docker:network_disconnect(
                       <<"nestd-fence">>, CId, opts())),
    ?assertEqual(ok, nestd_docker:network_remove(NetId, opts())),
    ?assertMatch({error, {docker_api, 404, _}},
                 nestd_docker:network_inspect(NetId, opts())).

demux_and_build_pure() ->
    Framed = <<1,0,0,0,3:32,"out",2,0,0,0,3:32,"err",
               1,0,0,0,1:32,"!">>,
    ?assertEqual(#{stdout => <<"out!">>, stderr => <<"err">>},
                 nestd_docker:demux(Framed)),
    ?assertEqual(#{stdout => <<"raw tty text">>, stderr => <<>>},
                 nestd_docker:demux(<<"raw tty text">>)),
    ?assertEqual(#{stdout => <<>>, stderr => <<>>},
                 nestd_docker:demux(<<>>)),
    ?assertMatch({error, {invalid_config, image_required}},
                 nestd_docker:build_create_body(#{})),
    {ok, {none, Body}} = nestd_docker:build_create_body(
                           #{image => <<"alpine">>,
                             cmd => <<"echo hi">>,
                             host_config => #{<<"NetworkMode">> => <<"host">>}}),
    ?assertEqual([<<"/bin/sh">>, <<"-c">>, <<"echo hi">>],
                 maps:get(<<"Cmd">>, Body)),
    %% raw host_config wins over generated
    ?assertEqual(<<"host">>, maps:get(<<"NetworkMode">>,
                                      maps:get(<<"HostConfig">>, Body))).

docker_api_error_typed() ->
    {error, {docker_api, 404, Body}} =
        nestd_docker:container_inspect(<<"nope">>, opts()),
    ?assert(string:find(Body, <<"No such container">>) =/= nomatch),
    ?assertMatch({error, {docker_api, 404, _}},
                 nestd_docker:image_inspect(<<"nope:latest">>, opts())),
    ?assertMatch({error, {docker_api, 404, _}},
                 nestd_docker:container_start(<<"nope">>, opts())).

%% ---------- fake Docker daemon ----------

start_fake() ->
    Path = "/tmp/nestd-v4d-" ++ os:getpid() ++ "-" ++
           integer_to_list(erlang:unique_integer([positive])) ++ ".sock",
    file:delete(Path),
    State = spawn(fun() -> fake_state(#{containers => #{},
                                        images => #{},
                                        networks => #{},
                                        execs => #{},
                                        archives => #{},
                                        requests => [],
                                        seq => 0}) end),
    {ok, Listen} = gen_tcp:listen(0, [{ifaddr, {local, Path}}, binary,
                                      {packet, raw}, {active, false},
                                      {reuseaddr, true}]),
    Acceptor = spawn(fun() -> accept_loop(Listen, State) end),
    {{Acceptor, State, Listen}, Path}.

stop_fake({Acceptor, State, Listen}, Path) ->
    exit(Acceptor, kill), exit(State, kill),
    gen_tcp:close(Listen), file:delete(Path), ok.

accept_loop(Listen, State) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            spawn(fun() -> handle_conn(Sock, State) end),
            accept_loop(Listen, State);
        {error, _} -> ok
    end.

handle_conn(Sock, State) ->
    case read_request(Sock, <<>>) of
        {ok, Method, Path, Headers, Body} ->
            State ! {request, self(), Method, Path, Headers, Body},
            receive
                {response, Status, ContentType, RespBody, Mode} ->
                    gen_tcp:send(Sock, build_response(Status, ContentType,
                                                      RespBody, Mode))
            after 5000 -> ok
            end;
        _ -> ok
    end,
    gen_tcp:close(Sock).

read_request(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Rest] ->
            [Line | HeaderLines] = binary:split(Head, <<"\r\n">>, [global]),
            [MethodBin, PathBin, _V] = binary:split(Line, <<" ">>, [global]),
            Headers = maps:from_list(
                        [case binary:split(L, <<":">>) of
                             [K, V] -> {string:lowercase(string:trim(K)),
                                        string:trim(V)};
                             [K] -> {string:lowercase(string:trim(K)), <<>>}
                         end || L <- HeaderLines, L =/= <<>>]),
            Len = binary_to_integer(
                    maps:get(<<"content-length">>, Headers, <<"0">>)),
            case read_body(Sock, Rest, Len) of
                {ok, Body} ->
                    Method = binary_to_atom(
                               string:lowercase(MethodBin), utf8),
                    {ok, Method, binary_to_list(PathBin), Headers, Body};
                E -> E
            end;
        [_] ->
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, Data} -> read_request(Sock, <<Acc/binary, Data/binary>>);
                E -> E
            end
    end.

read_body(_Sock, Acc, Len) when byte_size(Acc) >= Len ->
    <<Body:Len/binary, _/binary>> = Acc, {ok, Body};
read_body(Sock, Acc, Len) ->
    case gen_tcp:recv(Sock, 0, 5000) of
        {ok, Data} -> read_body(Sock, <<Acc/binary, Data/binary>>, Len);
        E -> E
    end.

build_response(Status, ContentType, Body, chunked) ->
    Half = byte_size(Body) div 2,
    <<A:Half/binary, B/binary>> = Body,
    [status_line(Status),
     <<"Content-Type: ", ContentType/binary, "\r\n">>,
     <<"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n">>,
     chunk(A), chunk(B), <<"0\r\n\r\n">>];
build_response(101, _ContentType, Body, hijack) ->
    [<<"HTTP/1.1 101 UPGRADED\r\nContent-Type: application/vnd.docker.raw-stream\r\n"
       "Connection: Upgrade\r\nUpgrade: tcp\r\n\r\n">>, Body];
build_response(Status, ContentType, Body, normal) ->
    [status_line(Status),
     <<"Content-Type: ", ContentType/binary, "\r\n">>,
     <<"Content-Length: ", (integer_to_binary(byte_size(Body)))/binary,
       "\r\nConnection: close\r\n\r\n">>, Body].

chunk(<<>>) -> <<>>;
chunk(Data) ->
    Size = string:lowercase(integer_to_binary(byte_size(Data), 16)),
    <<Size/binary, "\r\n", Data/binary, "\r\n">>.

status_line(Status) ->
    Text = case Status of
               200 -> <<"OK">>; 201 -> <<"Created">>;
               204 -> <<"No Content">>; 304 -> <<"Not Modified">>;
               404 -> <<"Not Found">>; 409 -> <<"Conflict">>;
               _ -> <<"X">>
           end,
    <<"HTTP/1.1 ", (integer_to_binary(Status))/binary, " ",
      Text/binary, "\r\n">>.

json_resp(Status, Value) ->
    {Status, <<"application/json">>, nestd_json:encode(Value), normal}.
err_resp(Status, Msg) -> json_resp(Status, #{<<"message">> => Msg}).
frame(Stream, Payload) ->
    <<Stream, 0, 0, 0, (byte_size(Payload)):32, Payload/binary>>.

fake_state(S) ->
    receive
        {get_requests, From} ->
            From ! {requests, lists:reverse(maps:get(requests, S))},
            fake_state(S);
        {request, From, Method, Path, Headers, Body} ->
            S1 = S#{requests := [{Method, Path, Headers, Body} |
                                 maps:get(requests, S)]},
            {Resp, S2} = route(Method, Path, Body, S1),
            {Status, ContentType, RespBody, Mode} = Resp,
            From ! {response, Status, ContentType, RespBody, Mode},
            fake_state(S2)
    end.

route(get, "/_ping", _Body, S) ->
    {{200, <<"text/plain">>, <<"OK">>, normal}, S};
route(get, "/version", _Body, S) ->
    {json_resp(200, #{<<"Version">> => <<"24.0.0-fake">>,
                      <<"ApiVersion">> => <<"1.43">>,
                      <<"Os">> => <<"linux">>,
                      <<"Arch">> => <<"amd64">>}), S};
route(Method, Path, Body, S) ->
    {PathOnly, Query} = split_query(Path),
    Segments = [uri_string:percent_decode(Seg)
                || Seg <- string:split(PathOnly, "/", all), Seg =/= ""],
    route_segments(Method, Segments, Query, Body, S).

split_query(Path) ->
    case string:split(Path, "?", all) of
        [P] -> {P, #{}};
        [P, Q | _] ->
            Pairs = [case string:split(KV, "=", all) of
                         [K, V] -> {K, uri_string:percent_decode(V)};
                         [K] -> {K, ""}
                     end || KV <- string:split(Q, "&", all), KV =/= ""],
            {P, maps:from_list(Pairs)}
    end.

route_segments(post, ["images", "create"], Query, _Body, S) ->
    Name = maps:get("fromImage", Query, ""),
    Tag = maps:get("tag", Query, "latest"),
    case Name of
        "missing" ->
            Line = nestd_json:encode(
                     #{<<"errorDetail">> =>
                           #{<<"message">> => <<"manifest unknown">>},
                       <<"error">> => <<"manifest unknown">>}),
            {{200, <<"application/json">>, <<Line/binary, "\n">>, chunked},
             S};
        _ ->
            Full = list_to_binary(Name ++ ":" ++ Tag),
            Events = [#{<<"status">> =>
                            <<"Pulling from library/",
                              (list_to_binary(Name))/binary>>},
                      #{<<"status">> => <<"Downloading">>,
                        <<"progressDetail">> => #{<<"current">> => 10,
                                                  <<"total">> => 10}},
                      #{<<"status">> =>
                            <<"Status: Downloaded newer image for ",
                              Full/binary>>}],
            Body = iolist_to_binary(
                     [[nestd_json:encode(E), "\n"] || E <- Events]),
            Images = maps:get(images, S),
            Info = #{<<"Id">> => <<"sha256:fake",
                                   (list_to_binary(Name))/binary>>,
                     <<"RepoTags">> => [Full]},
            {{200, <<"application/json">>, Body, chunked},
             S#{images := Images#{Full => Info}}}
    end;
route_segments(get, ["images", "json"], _Q, _Body, S) ->
    {json_resp(200, maps:values(maps:get(images, S))), S};
route_segments(get, ["images", Name, "json"], _Q, _Body, S) ->
    case maps:get(list_to_binary(Name), maps:get(images, S), none) of
        none -> {err_resp(404, <<"No such image">>), S};
        Info -> {json_resp(200, Info), S}
    end;
route_segments(delete, ["images", Name], _Q, _Body, S) ->
    Images = maps:remove(list_to_binary(Name), maps:get(images, S)),
    {json_resp(200, [#{<<"Deleted">> => list_to_binary(Name)}]),
     S#{images := Images}};
route_segments(post, ["containers", "create"], Query, Body, S) ->
    Seq = maps:get(seq, S) + 1,
    Id = <<"cid", (integer_to_binary(Seq))/binary>>,
    Config = nestd_json:decode(Body),
    Name = list_to_binary(maps:get("name", Query, binary_to_list(Id))),
    Container = #{id => Id, name => Name, config => Config,
                  running => false},
    Containers = maps:get(containers, S),
    {json_resp(201, #{<<"Id">> => Id, <<"Warnings">> => []}),
     S#{seq := Seq, containers := Containers#{Id => Container}}};
route_segments(get, ["containers", "json"], _Q, _Body, S) ->
    Listed = [#{<<"Id">> => maps:get(id, C),
                <<"Names">> => [<<"/", (maps:get(name, C))/binary>>],
                <<"Image">> => maps:get(<<"Image">>,
                                        maps:get(config, C), <<>>),
                <<"State">> => case maps:get(running, C) of
                                   true -> <<"running">>;
                                   false -> <<"exited">> end}
              || C <- maps:values(maps:get(containers, S))],
    {json_resp(200, Listed), S};
route_segments(Method, ["containers", IdStr, Action], Query, Body, S) ->
    case find_container(IdStr, S) of
        none -> {err_resp(404, <<"No such container">>), S};
        C -> container_action(Method, Action, Query, Body, C, S)
    end;
route_segments(delete, ["containers", IdStr], _Q, _Body, S) ->
    case find_container(IdStr, S) of
        none -> {err_resp(404, <<"No such container">>), S};
        C ->
            Id = maps:get(id, C),
            {{204, <<"text/plain">>, <<>>, normal},
             S#{containers := maps:remove(Id, maps:get(containers, S))}}
    end;
route_segments(post, ["commit"], Query, _Body, S) ->
    Seq = maps:get(seq, S) + 1,
    Id = <<"sha256:commit", (integer_to_binary(Seq))/binary>>,
    {json_resp(201, #{<<"Id">> => Id}), S#{seq := Seq}};
route_segments(post, ["exec", ExecId, "start"], _Q, _Body, S) ->
    case maps:get(list_to_binary(ExecId), maps:get(execs, S), none) of
        none -> {err_resp(404, <<"No such exec">>), S};
        Exec ->
            Out = exec_output(maps:get(cmd, Exec)),
            {{101, <<"application/vnd.docker.raw-stream">>,
              frame(1, Out), hijack}, S}
    end;
route_segments(get, ["exec", ExecId, "json"], _Q, _Body, S) ->
    case maps:get(list_to_binary(ExecId), maps:get(execs, S), none) of
        none -> {err_resp(404, <<"No such exec">>), S};
        Exec ->
            Code = case maps:get(cmd, Exec) of
                       [<<"false">>] -> 1; _ -> 0 end,
            {json_resp(200, #{<<"ID">> => list_to_binary(ExecId),
                              <<"Running">> => false,
                              <<"ExitCode">> => Code}), S}
    end;
route_segments(post, ["networks", "create"], _Q, Body, S) ->
    Config = nestd_json:decode(Body),
    Name = maps:get(<<"Name">>, Config),
    Exists = lists:any(fun(N) -> maps:get(<<"Name">>, N) =:= Name end,
                       maps:values(maps:get(networks, S))),
    case Exists of
        true -> {err_resp(409, <<"network already exists">>), S};
        false ->
            Seq = maps:get(seq, S) + 1,
            Id = <<"net", (integer_to_binary(Seq))/binary>>,
            Net = Config#{<<"Id">> => Id},
            {json_resp(201, #{<<"Id">> => Id, <<"Warning">> => <<>>}),
             S#{seq := Seq,
                networks := (maps:get(networks, S))#{Id => Net}}}
    end;
route_segments(get, ["networks"], _Q, _Body, S) ->
    {json_resp(200, maps:values(maps:get(networks, S))), S};
route_segments(get, ["networks", IdOrName], _Q, _Body, S) ->
    case find_network(IdOrName, S) of
        none -> {err_resp(404, <<"No such network">>), S};
        Net -> {json_resp(200, Net), S}
    end;
route_segments(delete, ["networks", IdOrName], _Q, _Body, S) ->
    case find_network(IdOrName, S) of
        none -> {err_resp(404, <<"No such network">>), S};
        Net ->
            Id = maps:get(<<"Id">>, Net),
            {{204, <<"text/plain">>, <<>>, normal},
             S#{networks := maps:remove(Id, maps:get(networks, S))}}
    end;
route_segments(post, ["networks", _IdOrName, Action], _Q, _Body, S)
  when Action =:= "connect"; Action =:= "disconnect" ->
    {{200, <<"text/plain">>, <<>>, normal}, S};
route_segments(_Method, _Segments, _Q, _Body, S) ->
    {err_resp(404, <<"no such route">>), S}.

%% Real daemon resolves containers by id, id prefix, or name.
find_container(IdOrName, S) ->
    Key = list_to_binary(IdOrName),
    Containers = maps:get(containers, S),
    case maps:get(Key, Containers, none) of
        none ->
            Matches = [C || C <- maps:values(Containers),
                            maps:get(name, C) =:= Key],
            case Matches of [C | _] -> C; [] -> none end;
        C -> C
    end.

find_network(IdOrName, S) ->
    Key = list_to_binary(IdOrName),
    Networks = maps:get(networks, S),
    case maps:get(Key, Networks, none) of
        none ->
            Matches = [N || N <- maps:values(Networks),
                            maps:get(<<"Name">>, N) =:= Key],
            case Matches of [N | _] -> N; [] -> none end;
        Net -> Net
    end.

container_action(post, "start", _Q, _Body, C, S) ->
    case maps:get(running, C) of
        true -> {{304, <<"text/plain">>, <<>>, normal}, S};
        false -> update_container(C#{running := true}, 204, S)
    end;
container_action(post, "stop", _Q, _Body, C, S) ->
    update_container(C#{running := false}, 204, S);
container_action(post, "kill", _Q, _Body, C, S) ->
    update_container(C#{running := false}, 204, S);
container_action(post, "pause", _Q, _Body, C, S) ->
    update_container(C#{paused => true}, 204, S);
container_action(post, "unpause", _Q, _Body, C, S) ->
    update_container(C#{paused => false}, 204, S);
container_action(get, "json", _Q, _Body, C, S) ->
    Config = maps:get(config, C),
    Host = maps:get(<<"HostConfig">>, Config, #{}),
    Info = #{<<"Id">> => maps:get(id, C),
             <<"Name">> => <<"/", (maps:get(name, C))/binary>>,
             <<"Config">> => Config,
             <<"HostConfig">> => Host,
             <<"State">> => #{<<"Running">> => maps:get(running, C),
                              <<"Status">> =>
                                  case maps:get(running, C) of
                                      true -> <<"running">>;
                                      false -> <<"exited">> end},
             <<"NetworkSettings">> =>
                 #{<<"Ports">> => maps:get(<<"PortBindings">>, Host, #{})}},
    {json_resp(200, Info), S};
container_action(get, "logs", _Q, _Body, _C, S) ->
    Body = <<(frame(1, <<"hello logs\n">>))/binary,
             (frame(2, <<"warn logs\n">>))/binary>>,
    {{200, <<"application/vnd.docker.raw-stream">>, Body, chunked}, S};
container_action(post, "exec", _Q, Body, C, S) ->
    Seq = maps:get(seq, S) + 1,
    ExecId = <<"exec", (integer_to_binary(Seq))/binary>>,
    ExecConfig = nestd_json:decode(Body),
    Exec = #{id => ExecId, container => maps:get(id, C),
             cmd => maps:get(<<"Cmd">>, ExecConfig, [])},
    {json_resp(201, #{<<"Id">> => ExecId}),
     S#{seq := Seq, execs := (maps:get(execs, S))#{ExecId => Exec}}};
container_action(put, "archive", _Q, Body, C, S) ->
    Archives = maps:get(archives, S),
    {{200, <<"text/plain">>, <<>>, normal},
     S#{archives := Archives#{maps:get(id, C) => Body}}};
container_action(get, "archive", _Q, _Body, C, S) ->
    case maps:get(maps:get(id, C), maps:get(archives, S), none) of
        none -> {err_resp(404, <<"No such path">>), S};
        Tar -> {{200, <<"application/x-tar">>, Tar, chunked}, S}
    end;
container_action(post, "wait", _Q, _Body, _C, S) ->
    {json_resp(200, #{<<"StatusCode">> => 0}), S};
container_action(get, "stats", _Q, _Body, C, S) ->
    {json_resp(200, #{<<"id">> => maps:get(id, C),
                      <<"cpu_stats">> => #{<<"cpu_usage">> =>
                                               #{<<"total_usage">> => 123}},
                      <<"memory_stats">> => #{<<"usage">> => 456,
                                              <<"limit">> => 268435456},
                      <<"networks">> => #{}}), S};
container_action(_Method, _Action, _Q, _Body, _C, S) ->
    {err_resp(404, <<"no such route">>), S}.

update_container(C, Status, S) ->
    Containers = maps:get(containers, S),
    {{Status, <<"text/plain">>, <<>>, normal},
     S#{containers := Containers#{maps:get(id, C) => C}}}.

exec_output([<<"echo">>, Text | _]) -> <<Text/binary, "\n">>;
exec_output([<<"/bin/sh">>, <<"-c">>, Script]) ->
    case Script of
        <<"echo ", Text/binary>> -> <<Text/binary, "\n">>;
        _ -> <<"ok\n">>
    end;
exec_output(_) -> <<"ok\n">>.

%% Container API 1:1 over Docker backend (fake daemon): default
%% backend is docker; unknown backends rejected typed.
container_backend_docker_fake() ->
    Started = case whereis(nestd_container) of
                  undefined -> {ok, _} = nestd_container:start_link(), true;
                  _ -> false end,
    Name = "dockertest" ++ os:getpid(),
    {ok, Name} = nestd_container:start(Name,
        #{class => "agent", image => "alpine:latest",
          operator => true, docker_socket => get(fake_sock)}),
    {ok, Status} = nestd_container:status(Name),
    ?assertEqual(docker, maps:get(backend, Status)),
    {ok, Out} = nestd_container:exec(Name, "echo hi"),
    ?assert(binary:match(Out, <<"hi">>) =/= nomatch),
    ok = nestd_container:file_put(Name, "/tmp/n.txt", <<"data">>),
    {ok, <<"data">>} = nestd_container:file_get(Name, "/tmp/n.txt"),
    ok = nestd_container:sleep(Name),
    ok = nestd_container:wake(Name),
    {ok, SnapImage} = nestd_container:snapshot(Name),
    ?assertEqual("nestd-snapshot:" ++ Name, SnapImage),
    ok = nestd_container:pause(Name),
    ok = nestd_container:unpause(Name),
    ok = nestd_container:stop(Name),
    ok = nestd_container:destroy(Name),
    ?assertMatch({error, {docker_unavailable, _}},
        nestd_container:start(Name ++ "x",
            #{class => "agent", operator => true, docker_socket => "/tmp/no-docker.sock"})),
    case Started of true -> gen_server:stop(nestd_container); false -> ok end,
    ok.
