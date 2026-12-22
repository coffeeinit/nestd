%% Signed operator requests: HMAC-SHA256 over
%% Method\nPath\nTimestamp\nNonce\nSHA256(Body), 30s window,
%% nonce replay guard (ETS, entries expire with window).
-module(nestd_auth).
-behaviour(gen_server).
-export([start_link/0, sign/6, verify/6, secret/0, secret_file/0,
         auth_required/0, data_auth_required/0, authorized/4,
         ensure_nonce_table/0, data_token/0, data_credential/0,
         validate_boot/0,
         token_equals/2]).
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
%% Data credential is SEPARATE from the operator secret:
%% NESTD_DATA_TOKEN (env) / data_token (config/app env). Only when
%% no data token is configured does the operator secret still work
%% on data routes (documented fallback; operator CLI path args are
%% then restricted to the store dir, see nestd_cli). Bearer or
%% HMAC signed with the data credential.
data_token() ->
    case os:getenv("NESTD_DATA_TOKEN") of
        false ->
            case application:get_env(nestd, data_token, none) of
                none -> none;
                V -> to_bin(V)
            end;
        V -> list_to_binary(V)
    end.
data_credential() ->
    case data_token() of none -> secret(); T -> T end.
token_equals(A, B) when is_binary(A), is_binary(B) ->
    byte_size(A) =:= byte_size(B) andalso crypto:hash_equals(A, B);
token_equals(_, _) -> false.
%% Fail closed at boot: explicit empty/short (<16) operator secret
%% or data token, or data token == operator secret, refuses boot.
%% A generated file secret is 64 hex chars and passes.
validate_boot() ->
    Checks = [fun() -> check_secret(operator_secret, secret(),
                                     auth_required()) end,
              fun() -> case data_token() of
                           none -> ok;
                           T -> check_secret(data_token, T, true)
                       end end,
              fun() -> case data_token() of
                           none -> ok;
                           T -> case token_equals(T, secret()) of
                                    true -> {error, data_token_equals_operator_secret};
                                    false -> ok
                                end
                       end end],
    first_error(Checks).
check_secret(_Name, _S, false) -> ok;
check_secret(_Name, S, true) when is_binary(S), byte_size(S) >= 16 -> ok;
check_secret(Name, _S, true) -> {error, {secret_too_short, Name, min_16}}.
first_error([]) -> ok;
first_error([F | Rest]) ->
    case F() of ok -> first_error(Rest); {error, _} = E -> E end.
to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> list_to_binary(L);
to_bin(_) -> <<>>.
authorized(Headers, Method, Path, Body) ->
    Cred = data_credential(),
    Bearer = maps:get(<<"authorization">>, Headers, none),
    case Bearer of
        <<"Bearer ", Token/binary>> ->
            case token_equals(string:trim(Token), Cred) of
                true -> ok; false -> {error, bad_token} end;
        _ -> verify(Cred, Method, Path, Body, Headers,
                    erlang:system_time(second))
    end.
secret_file() -> filename:join(nestd_store:dir(), "operator.secret").
secret() ->
    case os:getenv("NESTD_OPERATOR_SECRET") of
        false ->
            case application:get_env(nestd, operator_secret, none) of
                none -> file_secret();
                S -> to_bin(S)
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
              cond_error(not token_equals(Expected, Sig), bad_signature,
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
    case validate_boot() of
        ok -> init_ok();
        {error, Reason} -> {stop, {invalid_secret_config, Reason}}
    end.
init_ok() ->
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
