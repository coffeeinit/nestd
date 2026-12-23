%% Cross-node peer transport over mutual TLS: ssl listener and
%% client, both verify_peer against a CA bundle, server requires
%% a client certificate (fail_if_no_peer_cert). Inside the TLS
%% channel every frame is additionally HMAC-SHA256 signed with a
%% shared secret (timestamp + nonce, 30s window, replay guard),
%% so a valid certificate alone cannot forge peer messages.
%% Frame: <<Len:32, Ts:64/signed, NonceLen:16, Nonce, Sig:32,
%% Body>>, Body = term_to_binary(Payload),
%% Sig = HMAC(secret, Ts || "." || Nonce || "." || Body).
%% Raw header: HMAC verified BEFORE any binary_to_term, so an
%% unauthenticated compressed-ETF frame cannot expand in
%% memory; compressed Body is rejected too. Wire format
%% changed in the security fix: upgrade both ends together.
-module(nestd_peer_tls).
-export([start_link/1, stop/1, port/1, forward/3, forward/4]).

-define(WINDOW_SEC, 30).
-define(MAX_FRAME, 16 * 1024 * 1024).

%% start_link(#{port => 0, certfile, keyfile, cacertfile,
%%              secret => binary(), handler => fun/1})
%%   -> {ok, Pid, Port} | {error, _}
%% Default handler: {ping, X} -> {pong, X}.
start_link(Opts) ->
    case check_files(Opts, [certfile, keyfile, cacertfile]) of
        ok ->
            {ok, _} = application:ensure_all_started(ssl),
            Parent = self(),
            Pid = spawn_link(fun() -> server_init(Parent, Opts) end),
            receive
                {peer_tls_listening, Pid, Port} -> {ok, Pid, Port};
                {peer_tls_error, Pid, Reason} -> {error, Reason}
            after 5000 -> {error, listen_timeout}
            end;
        {error, _} = E -> E
    end.

stop(Pid) -> Pid ! stop, ok.

port(Pid) ->
    Pid ! {port, self()},
    receive {peer_tls_port, Pid, Port} -> Port
    after 5000 -> {error, timeout} end.

check_files(_Opts, []) -> ok;
check_files(Opts, [Field | Rest]) ->
    case maps:find(Field, Opts) of
        error -> {error, {missing_option, Field}};
        {ok, Path} ->
            case filelib:is_file(Path) of
                true -> check_files(Opts, Rest);
                false -> {error, {file_not_found, Field, Path}}
            end
    end.

server_init(Parent, Opts) ->
    SslOpts = [binary, {active, false}, {reuseaddr, true},
               {packet, raw},
               {certfile, maps:get(certfile, Opts)},
               {keyfile, maps:get(keyfile, Opts)},
               {cacertfile, maps:get(cacertfile, Opts)},
               {verify, verify_peer},
               {fail_if_no_peer_cert, true},
               {versions, ['tlsv1.2', 'tlsv1.3']}],
    case ssl:listen(maps:get(port, Opts, 0), SslOpts) of
        {error, Reason} ->
            Parent ! {peer_tls_error, self(), {tls_listen_failed, Reason}};
        {ok, Listen} ->
            {ok, {_, Port}} = ssl:sockname(Listen),
            Nonces = ets:new(peer_tls_nonces, [public, set]),
            Parent ! {peer_tls_listening, self(), Port},
            accept_loop(Listen, Port, Opts, Nonces)
    end.

accept_loop(Listen, Port, Opts, Nonces) ->
    receive
        stop -> ssl:close(Listen), ok;
        {port, From} ->
            From ! {peer_tls_port, self(), Port},
            accept_loop(Listen, Port, Opts, Nonces)
    after 0 ->
        case ssl:transport_accept(Listen, 200) of
            {ok, Sock} ->
                spawn(fun() -> conn(Sock, Opts, Nonces) end),
                accept_loop(Listen, Port, Opts, Nonces);
            {error, timeout} -> accept_loop(Listen, Port, Opts, Nonces);
            {error, _} -> ok
        end
    end.

conn(Sock, Opts, Nonces) ->
    Secret = maps:get(secret, Opts, <<>>),
    Handler = maps:get(handler, Opts, fun default_handler/1),
    case ssl:handshake(Sock, 10000) of
        {ok, SslSock} ->
            case recv_frame(SslSock, 10000) of
                {ok, Frame} ->
                    Reply = case verify_frame(Secret, Frame, Nonces) of
                                {ok, Payload} ->
                                    case (catch Handler(Payload)) of
                                        {'EXIT', Reason} ->
                                            {error, {handler_crashed,
                                                     Reason}};
                                        R -> {ok, R}
                                    end;
                                {error, Reason} -> {error, Reason}
                            end,
                    ssl:send(SslSock, encode_frame(Secret, Reply));
                _ -> ok
            end,
            ssl:close(SslSock);
        {error, _} ->
            catch ssl:close(Sock), ok
    end.

default_handler({ping, X}) -> {pong, X};
default_handler(Other) -> {error, {unknown_payload, Other}}.

%% forward({Host, Port}, Opts, Payload) -> {ok, Reply} | {error, _}
%% Opts: certfile, keyfile, cacertfile, secret,
%%       server_name (SNI + hostname check, default Host).
%% Omitting certfile/keyfile sends no client certificate; a
%% correctly configured server rejects that (handshake error on
%% TLS 1.2, first recv/send error on TLS 1.3) -- both surface
%% here as {error, _}, never a fake success.
forward(Addr, Opts, Payload) -> forward(Addr, Opts, Payload, 10000).

forward({Host, Port}, Opts, Payload, Timeout) ->
    case check_files(Opts, [cacertfile]) of
        {error, _} = E -> E;
        ok ->
            {ok, _} = application:ensure_all_started(ssl),
            Secret = maps:get(secret, Opts, <<>>),
            ServerName = maps:get(server_name, Opts, Host),
            CertOpts = case {maps:find(certfile, Opts),
                             maps:find(keyfile, Opts)} of
                           {{ok, Cert}, {ok, Key}} ->
                               [{certfile, Cert}, {keyfile, Key}];
                           _ -> []
                       end,
            SslOpts = [binary, {active, false}, {packet, raw},
                       {verify, verify_peer},
                       {cacertfile, maps:get(cacertfile, Opts)},
                       {server_name_indication, ServerName},
                       {customize_hostname_check,
                        [{match_fun,
                          public_key:pkix_verify_hostname_match_fun(
                            https)}]},
                       {versions, ['tlsv1.2', 'tlsv1.3']}] ++ CertOpts,
            case ssl:connect(Host, Port, SslOpts, Timeout) of
                {error, Reason} -> {error, {connect_failed, Reason}};
                {ok, Sock} ->
                    Result = exchange(Sock, Secret, Payload, Timeout),
                    ssl:close(Sock),
                    Result
            end
    end.

exchange(Sock, Secret, Payload, Timeout) ->
    case ssl:send(Sock, encode_frame(Secret, Payload)) of
        {error, Reason} -> {error, {send_failed, Reason}};
        ok ->
            case recv_frame(Sock, Timeout) of
                {ok, Frame} ->
                    %% Client-side nonce table is per-call; replay
                    %% protection that matters is server-side.
                    Nonces = ets:new(peer_tls_client_nonces, [set]),
                    Result = case verify_frame(Secret, Frame, Nonces) of
                                 {ok, {ok, Reply}} -> {ok, Reply};
                                 {ok, {error, Reason}} -> {error, Reason};
                                 {ok, Other} -> {ok, Other};
                                 E -> E
                             end,
                    ets:delete(Nonces),
                    Result;
                {error, Reason} -> {error, {recv_failed, Reason}}
            end
    end.

encode_frame(Secret, Payload) ->
    Body = term_to_binary(Payload),
    Ts = erlang:system_time(second),
    Nonce = <<(integer_to_binary(
                 erlang:unique_integer([positive, monotonic])))/binary,
              "-", (integer_to_binary(
                      erlang:system_time(microsecond)))/binary>>,
    Sig = sign(Secret, Ts, Nonce, Body),
    Frame = <<Ts:64/signed, (byte_size(Nonce)):16, Nonce/binary,
              Sig/binary, Body/binary>>,
    <<(byte_size(Frame)):32, Frame/binary>>.

sign(Secret, Ts, Nonce, Body) ->
    crypto:mac(hmac, sha256, Secret,
               <<(integer_to_binary(Ts))/binary, ".", Nonce/binary,
                 ".", Body/binary>>).

%% Raw header parse only; bounded nonce, exact 32-byte Sig,
%% 30s window, nonce consumed only on a valid signature.
verify_frame(Secret, <<Ts:64/signed, NonceLen:16, Rest/binary>>,
             Nonces)
  when NonceLen >= 1, NonceLen =< 128,
       byte_size(Rest) >= NonceLen + 32 ->
    <<Nonce:NonceLen/binary, Sig:32/binary, Body/binary>> = Rest,
    Now = erlang:system_time(second),
    Expected = sign(Secret, Ts, Nonce, Body),
    if abs(Now - Ts) > ?WINDOW_SEC -> {error, stale_timestamp};
       true ->
            case crypto:hash_equals(Sig, Expected) of
                false -> {error, bad_signature};
                true ->
                    case ets:insert_new(Nonces, {Nonce, Ts}) of
                        false -> {error, replay};
                        true -> decode_body(Body)
                    end
            end
    end;
verify_frame(_Secret, _Frame, _Nonces) -> {error, bad_frame}.

decode_body(<<131, 80, _/binary>>) -> {error, bad_payload};
decode_body(Body) ->
    case (catch binary_to_term(Body, [safe])) of
        {'EXIT', _} -> {error, bad_payload};
        Payload -> {ok, Payload}
    end.

recv_frame(Sock, Timeout) ->
    case ssl:recv(Sock, 4, Timeout) of
        {ok, <<Len:32>>} when Len =< ?MAX_FRAME ->
            ssl:recv(Sock, Len, Timeout);
        {ok, _} -> {error, frame_too_large};
        E -> E
    end.
