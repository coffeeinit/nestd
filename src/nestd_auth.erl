%% Signed operator requests: HMAC-SHA256 over
%% Method\nPath\nTimestamp\nNonce\nSHA256(Body), 30s window,
%% nonce replay guard (ETS, entries expire with window).
-module(nestd_auth).
-behaviour(gen_server).
-export([start_link/0, sign/6, verify/6, secret/0, ensure_nonce_table/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(TAB, nestd_auth_nonces).
-define(WINDOW, 30).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
secret() -> application:get_env(nestd, operator_secret, none).

sign(Secret, Method, Path, Body, Timestamp, Nonce) ->
    Payload = payload(Method, Path, Body, Timestamp, Nonce),
    hex(crypto:mac(hmac, sha256, Secret, Payload)).

verify(Secret, Method, Path, Body, Headers, NowSec) ->
    Ts = maps:get(<<"x-nestd-ts">>, Headers, none),
    Nonce = maps:get(<<"x-nestd-nonce">>, Headers, none),
    Sig = maps:get(<<"x-nestd-signature">>, Headers, none),
    case {Ts, Nonce, Sig} of
        {none, _, _} -> {error, missing_signature};
        {_, none, _} -> {error, missing_signature};
        {_, _, none} -> {error, missing_signature};
        _ ->
            TsInt = binary_to_integer(Ts),
            Expected = sign(Secret, Method, Path, Body, TsInt, Nonce),
            cond_error(abs(NowSec - TsInt) > ?WINDOW, stale_timestamp,
              cond_error(Expected =/= Sig, bad_signature,
                check_nonce(Nonce, NowSec)))
    end.

cond_error(true, Reason, _) -> {error, Reason};
cond_error(false, _, Next) -> Next.

ensure_nonce_table() ->
    case ets:info(?TAB) of
        undefined ->
            try ets:new(?TAB, [named_table, public, set]), ok
            catch error:badarg -> ok end;
        _ -> ok
    end.

check_nonce(Nonce, NowSec) ->
    ensure_nonce_table(),
    case ets:insert_new(?TAB, {Nonce, NowSec}) of
        true -> ok;
        false -> {error, replay}
    end.

payload(Method, Path, Body, Timestamp, Nonce) ->
    iolist_to_binary([Method, "\n", Path, "\n",
                      integer_to_binary(Timestamp), "\n", Nonce, "\n",
                      hex(crypto:hash(sha256, Body))]).

hex(Bin) -> << <<(hex_c(H)), (hex_c(L))>> || <<H:4, L:4>> <= Bin >>.
hex_c(N) when N < 10 -> $0 + N;
hex_c(N) -> $a + N - 10.

init([]) ->
    ensure_nonce_table(),
    erlang:send_after(60000, self(), sweep),
    {ok, #{}}.
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(sweep, S) ->
    Now = erlang:system_time(second),
    ets:select_delete(?TAB, [{{'_', '$1'}, [{'<', '$1', Now - ?WINDOW * 2}],
                              [true]}]),
    erlang:send_after(60000, self(), sweep),
    {noreply, S};
handle_info(_, S) -> {noreply, S}.
