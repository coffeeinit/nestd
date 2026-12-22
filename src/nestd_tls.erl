%% TLS listener (ssl app) serving the same health/metrics surface as
%% nestd_http (its route/4 is private, so the two public routes are
%% mirrored here; everything else 404). Self-signed cert generation
%% via the openssl binary when present.
-module(nestd_tls).
-export([start/3, start_link/3, stop/1, port/1, generate_self_signed/1]).

start(Port, CertFile, KeyFile) -> start_listener(Port, CertFile, KeyFile, false).
start_link(Port, CertFile, KeyFile) -> start_listener(Port, CertFile, KeyFile, true).

start_listener(Port, CertFile, KeyFile, Link) ->
    case {filelib:is_file(CertFile), filelib:is_file(KeyFile)} of
        {false, _} -> {error, {cert_not_found, CertFile}};
        {_, false} -> {error, {key_not_found, KeyFile}};
        {true, true} ->
            {ok, _} = application:ensure_all_started(ssl),
            Opts = [binary, {active, false}, {reuseaddr, true},
                    {certfile, CertFile}, {keyfile, KeyFile},
                    {versions, ['tlsv1.2', 'tlsv1.3']}],
            case ssl:listen(Port, Opts) of
                {error, R} -> {error, {tls_listen_failed, R}};
                {ok, Listen} ->
                    {ok, {_, ActualPort}} = ssl:sockname(Listen),
                    Spawn = case Link of true -> fun spawn_link/1;
                                         false -> fun spawn/1 end,
                    Pid = Spawn(fun() -> accept(Listen) end),
                    {ok, Pid, ActualPort}
            end
    end.

stop(Pid) -> exit(Pid, shutdown), ok.
port({_Pid, Port}) -> Port.

accept(Listen) ->
    case ssl:transport_accept(Listen, 5000) of
        {ok, Sock} ->
            spawn(fun() -> handle_conn(Sock) end),
            accept(Listen);
        {error, timeout} -> accept(Listen);
        {error, _} -> ok
    end.

handle_conn(Sock) ->
    case ssl:handshake(Sock, 5000) of
        {ok, SslSock} ->
            case recv_request(SslSock, <<>>) of
                {ok, Method, Path} ->
                    catch nestd_telemetry:inc(https_requests),
                    {Code, Resp} = route(Method, Path),
                    ssl:send(SslSock, ["HTTP/1.1 ", integer_to_binary(Code),
                                       " OK\r\nContent-Type: application/json"
                                       "\r\nContent-Length: ",
                                       integer_to_binary(byte_size(Resp)),
                                       "\r\nConnection: close\r\n\r\n", Resp]);
                _ -> ok
            end,
            ssl:close(SslSock);
        {error, _} -> catch ssl:close(Sock), ok
    end.

route(<<"GET">>, <<"/health">>) ->
    {200, nestd_json:encode(#{status => <<"ok">>, service => <<"nestd">>,
                                 version => list_to_binary(version()), tls => true})};
route(<<"GET">>, <<"/metrics">>) ->
    Snap = case catch nestd_telemetry:snapshot() of
               M when is_map(M) -> M;
               _ -> #{}
           end,
    {200, nestd_json:encode(Snap)};
route(_, _) ->
    {404, nestd_json:encode(#{error => <<"not_found">>})}.

recv_request(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, _Body] ->
            [Line | _] = binary:split(Head, <<"\r\n">>),
            case binary:split(Line, <<" ">>, [global]) of
                [Method, Path, _] -> {ok, Method, Path};
                _ -> {error, bad_request}
            end;
        _ ->
            case ssl:recv(Sock, 0, 5000) of
                {ok, Data} -> recv_request(Sock, <<Acc/binary, Data/binary>>);
                E -> E
            end
    end.

%% -> {ok, #{cert => Path, key => Path}} | {error, openssl_not_found}
%%    | {error, {openssl_failed, Status, Output}}
generate_self_signed(Dir) ->
    case os:find_executable("openssl") of
        false -> {error, openssl_not_found};
        Openssl ->
            ok = filelib:ensure_dir(filename:join(Dir, "dummy")),
            Cert = filename:join(Dir, "cert.pem"),
            Key = filename:join(Dir, "key.pem"),
            Args = ["req", "-x509", "-newkey", "rsa:2048",
                    "-keyout", Key, "-out", Cert,
                    "-days", "365", "-nodes", "-subj", "/CN=localhost",
                    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"],
            Port = open_port({spawn_executable, Openssl},
                             [{args, Args}, binary, exit_status,
                              stderr_to_stdout]),
            case collect(Port, <<>>, 30000) of
                {ok, _Out} -> {ok, #{cert => Cert, key => Key}};
                E -> E
            end
    end.

collect(Port, Acc, Timeout) ->
    receive
        {Port, {data, Data}} -> collect(Port, <<Acc/binary, Data/binary>>, Timeout);
        {Port, {exit_status, 0}} -> {ok, Acc};
        {Port, {exit_status, Status}} -> {error, {openssl_failed, Status, Acc}}
    after Timeout ->
        catch port_close(Port),
        {error, {openssl_timeout, Timeout}}
    end.

version() ->
    _ = application:load(nestd),
    case application:get_key(nestd, vsn) of
        {ok, Vsn} -> Vsn;
        undefined -> "unknown"
    end.
