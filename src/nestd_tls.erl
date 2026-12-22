%% TLS termination (ssl app): same HTTP/1.1 JSON API as
%% nestd_http (shared route/4, so auth/RBAC/queue tokens behave
%% identically), over TLS 1.2/1.3. Wired into nestd_sup when
%% configured; unconfigured = not started, plain HTTP unchanged.
%%
%% Config (env wins over nestd.yml / app env):
%%   NESTD_TLS_PORT      / tls_port       (0 = ephemeral)
%%   NESTD_TLS_CERT_FILE / tls_cert_file
%%   NESTD_TLS_KEY_FILE  / tls_key_file
%% All three or none: partial config fails boot
%% (validate_config/0, called from nestd_app). Bind address
%% follows nestd_http:bind_ip/0 (127.0.0.1 unless NESTD_BIND).
%% Self-signed cert generation via the openssl binary when
%% present (generate_self_signed/1, dev/test).
-module(nestd_tls).
-behaviour(gen_server).
-export([start/3, start_link/0, start_link/3, stop/1, port/0,
         port/1, config/0, validate_config/0,
         generate_self_signed/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2]).

start(Port, CertFile, KeyFile) ->
    case gen_server:start(?MODULE, {Port, CertFile, KeyFile}, []) of
        {ok, Pid} -> {ok, Pid, port(Pid)};
        {error, _} = E -> E
    end.
start_link(Port, CertFile, KeyFile) ->
    case gen_server:start_link(?MODULE, {Port, CertFile, KeyFile}, []) of
        {ok, Pid} -> {ok, Pid, port(Pid)};
        {error, _} = E -> E
    end.
%% Supervisor entry: registered, config-driven. Only added to
%% the tree when config/0 is {ok, _} (see nestd_sup).
start_link() ->
    case config() of
        {ok, #{port := Port, cert := Cert, key := Key}} ->
            gen_server:start_link({local, ?MODULE}, ?MODULE,
                                  {Port, Cert, Key}, []);
        disabled -> {error, tls_not_configured};
        {error, _} = E -> E
    end.
stop(Pid) ->
    case catch gen_server:stop(Pid) of
        ok -> ok;
        _ -> exit(Pid, shutdown), ok
    end.
port() -> port(?MODULE).
port({_Pid, Port}) -> Port;
port(Pid) -> gen_server:call(Pid, port).

%% config() -> disabled | {ok, #{port, cert, key}} | {error, _}
config() ->
    Port = cfg_value("NESTD_TLS_PORT", tls_port),
    Cert = cfg_value("NESTD_TLS_CERT_FILE", tls_cert_file),
    Key = cfg_value("NESTD_TLS_KEY_FILE", tls_key_file),
    case {Port, Cert, Key} of
        {none, none, none} -> disabled;
        {none, _, _} -> {error, {tls_config_incomplete, tls_port}};
        {_, none, _} -> {error, {tls_config_incomplete, tls_cert_file}};
        {_, _, none} -> {error, {tls_config_incomplete, tls_key_file}};
        _ ->
            case parse_port(Port) of
                {ok, P} -> {ok, #{port => P, cert => to_list(Cert),
                                  key => to_list(Key)}};
                error -> {error, {invalid_tls_port, Port}}
            end
    end.
cfg_value(Env, AppEnv) ->
    case os:getenv(Env) of
        false ->
            case application:get_env(nestd, AppEnv, none) of
                none -> none;
                V -> V
            end;
        V -> V
    end.
parse_port(P) when is_integer(P), P >= 0, P =< 65535 -> {ok, P};
parse_port(P) when is_list(P) ->
    case (catch list_to_integer(string:trim(P))) of
        I when is_integer(I), I >= 0, I =< 65535 -> {ok, I};
        _ -> error
    end;
parse_port(P) when is_binary(P) -> parse_port(binary_to_list(P));
parse_port(_) -> error.
to_list(B) when is_binary(B) -> binary_to_list(B);
to_list(L) when is_list(L) -> L.

%% Boot check: disabled is fine; partial config, bad port, or
%% missing cert/key files fail closed before the sup starts.
validate_config() ->
    case config() of
        disabled -> ok;
        {error, _} = E -> E;
        {ok, #{cert := Cert, key := Key}} ->
            case {filelib:is_file(Cert), filelib:is_file(Key)} of
                {false, _} -> {error, {cert_not_found, Cert}};
                {_, false} -> {error, {key_not_found, Key}};
                {true, true} -> ok
            end
    end.

init({Port, CertFile, KeyFile}) ->
    case {filelib:is_file(CertFile), filelib:is_file(KeyFile)} of
        {false, _} -> {stop, {cert_not_found, CertFile}};
        {_, false} -> {stop, {key_not_found, KeyFile}};
        {true, true} ->
            {ok, _} = application:ensure_all_started(ssl),
            Opts = [binary, {active, false}, {reuseaddr, true},
                    {ip, nestd_http:bind_ip()},
                    {certfile, CertFile}, {keyfile, KeyFile},
                    {versions, ['tlsv1.2', 'tlsv1.3']},
                    {backlog, 1024}],
            case ssl:listen(Port, Opts) of
                {error, R} -> {stop, {tls_listen_failed, R}};
                {ok, Listen} ->
                    {ok, {_, ActualPort}} = ssl:sockname(Listen),
                    spawn_link(fun() -> accept(Listen) end),
                    {ok, #{listen => Listen, port => ActualPort}}
            end
    end.

handle_call(port, _From, S) -> {reply, maps:get(port, S), S};
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.
terminate(_Reason, #{listen := Listen}) ->
    catch ssl:close(Listen), ok;
terminate(_Reason, _S) -> ok.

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
            Deadline = erlang:monotonic_time(millisecond) +
                application:get_env(nestd, http_deadline_ms, 30000),
            case recv_request(SslSock, <<>>, Deadline) of
                {ok, Method, Path, Headers, Body} ->
                    catch nestd_telemetry:inc(https_requests),
                    %% Same typed-error contract as plain HTTP:
                    %% a route exception is a JSON 400/500, never
                    %% a crashed connection with an empty reply.
                    {Code, CType, Resp} =
                        try nestd_http:route(Method, Path, Headers,
                                             Body) of
                            {C, T, R} when is_integer(C),
                                           is_binary(R) -> {C, T, R};
                            _ -> {500, <<"application/json">>,
                                  <<"{\"error\":\"internal\"}">>}
                        catch throw:bad_json ->
                                  {400, <<"application/json">>,
                                   <<"{\"error\":\"invalid_json\"}">>};
                              _:_ ->
                                  {500, <<"application/json">>,
                                   <<"{\"error\":\"internal\"}">>}
                        end,
                    ssl:send(SslSock,
                             ["HTTP/1.1 ", integer_to_binary(Code), " ",
                              nestd_http:status_text(Code),
                              "\r\nContent-Type: ", CType,
                              "\r\nX-Content-Type-Options: nosniff",
                              "\r\nContent-Length: ",
                              integer_to_binary(byte_size(Resp)),
                              "\r\nConnection: close\r\n\r\n", Resp]);
                {error, body_too_large} ->
                    ssl:send(SslSock, "HTTP/1.1 413 Payload Too Large\r\n"
                                      "Content-Length: 0\r\n"
                                      "Connection: close\r\n\r\n");
                {error, bad_request} ->
                    ssl:send(SslSock, "HTTP/1.1 400 Bad Request\r\n"
                                      "Content-Type: application/json\r\n"
                                      "Content-Length: 21\r\n"
                                      "Connection: close\r\n\r\n"
                                      "{\"error\":\"bad_request\"}");
                _ -> ok
            end,
            ssl:close(SslSock);
        {error, _} -> catch ssl:close(Sock), ok
    end.

%% Same caps as nestd_http: 64 KiB head, max_body_bytes body,
%% one total deadline.
recv_request(Sock, Acc, Deadline) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Body] when byte_size(Head) =< 65536 ->
            case nestd_http:content_length(Head) of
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
                   %% Identical strict grammar to plain HTTP
                   %% (origin-form, HTTP/1.0|1.1, no obs-fold,
                   %% no Transfer-Encoding, single Host): TLS
                   %% must not be the laxer front door.
                   case nestd_http:valid_request(Line, HeaderLines) of
                       {ok, Method, Path} ->
                           {ok, Method, Path,
                            nestd_http:parse_headers(HeaderLines),
                            binary:part(Body, 0, Len)};
                       error -> {error, bad_request}
                   end;
               false ->
                   case recv_chunk(Sock, Deadline) of
                       {ok, Data} ->
                           recv_body(Sock, Head,
                                     <<Body/binary, Data/binary>>,
                                     Len, Deadline);
                       E -> E
                   end
           end
    end.
recv_more(Sock, Acc, Deadline, header) ->
    case recv_chunk(Sock, Deadline) of
        {ok, Data} -> recv_request(Sock, <<Acc/binary, Data/binary>>,
                                   Deadline);
        E -> E
    end.
recv_chunk(Sock, Deadline) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    case Remaining =< 0 of
        true -> {error, timeout};
        false -> ssl:recv(Sock, 0, min(Remaining, 5000))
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
                    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
                    %% CA:TRUE so clients can verify_peer against
                    %% this self-signed cert as its own CA.
                    "-addext", "basicConstraints=critical,CA:TRUE"],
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
