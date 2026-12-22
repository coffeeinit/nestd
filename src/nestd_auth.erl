%% Signed operator requests: HMAC-SHA256 over
%% Method\nPath\nTimestamp\nNonce\nSHA256(Body), 30s window,
%% nonce replay guard (ETS, entries expire with window).
-module(nestd_auth).
-behaviour(gen_server).
-export([start_link/0, sign/6, verify/6, secret/0, secret_file/0,
         auth_required/0, data_auth_required/0, authorized/4,
         ensure_nonce_table/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(TAB, nestd_auth_nonces).
-define(WINDOW, 30).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
%% v1.2.0: operator auth ON by default. Secret resolution:
%% NESTD_OPERATOR_SECRET env > app env > generated file
%% <store_dir>/operator.secret (0600, created once, reused).
%% Explicit opt-out only: NESTD_OPERATOR_AUTH=off.
auth_required() -> os:getenv("NESTD_OPERATOR_AUTH") =/= "off".
%% Data API (cell/queue/pubsub/rpc/sql/kv/fleet/deploy/metrics):
%% auth ON by default, explicit opt-out NESTD_DATA_AUTH=off
%% (local dev only). App env data_auth=false is test/dev opt-out.
data_auth_required() ->
    os:getenv("NESTD_DATA_AUTH") =/= "off" andalso
    application:get_env(nestd, data_auth, true) =/= false.
%% authorized(Headers, Method, Path, Body): Bearer secret OR
%% HMAC signature headers (same scheme as operator).
authorized(Headers, Method, Path, Body) ->
    Secret = secret(),
    Bearer = maps:get(<<"authorization">>, Headers, none),
    case Bearer of
        <<"Bearer ", Token/binary>> ->
            case byte_size(string:trim(Token)) =:= byte_size(Secret) andalso
                 crypto:hash_equals(string:trim(Token), Secret) of
                true -> ok; false -> {error, bad_token} end;
        _ -> verify(Secret, Method, Path, Body, Headers,
                    erlang:system_time(second))
    end.
secret_file() -> filename:join(nestd_store:dir(), "operator.secret").
secret() ->
    case os:getenv("NESTD_OPERATOR_SECRET") of
        false ->
            case application:get_env(nestd, operator_secret, none) of
                none -> file_secret();
                S -> S
            end;
        S -> list_to_binary(S)
    end.
file_secret() ->
    Path = secret_file(),
    case file:read_file(Path) of
        {ok, Bin} -> string:trim(Bin);
        _ ->
            Secret = hex(crypto:strong_rand_bytes(32)),
            ok = filelib:ensure_dir(Path),
            case file:write_file(Path, Secret, [exclusive]) of
                ok -> file:change_mode(Path, 8#600), Secret;
                {error, eexist} ->
                    {ok, Bin} = file:read_file(Path), string:trim(Bin)
            end
    end.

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
            TsInt = case (catch binary_to_integer(Ts)) of
                        I when is_integer(I) -> I; _ -> -1 end,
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
    %% create operator.secret at boot so CLI clients can sign
    case auth_required() of true -> _ = secret(); false -> ok end,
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
