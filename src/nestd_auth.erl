%% Signed operator requests: HMAC-SHA256 over
%% Method\nPath\nTimestamp\nNonce\nSHA256(Body), 30s window,
%% nonce replay guard (ETS, entries expire with window).
%%
%% RBAC roles (data < operator < admin), Bearer or HMAC:
%%   data     NESTD_DATA_TOKEN / data_token
%%            cell/kv/queue/pubsub/rpc/sql + WS only.
%%   operator NESTD_OPERATOR_TOKEN / operator_token
%%            data routes + /metrics /fleet/* /deploy/* +
%%            /operator/status + non-destructive /operator/cli.
%%   admin    NESTD_ADMIN_TOKEN / admin_token
%%            everything, incl. destructive operator CLI
%%            (backup/restore, deploy/rollback/prune,
%%            cell delete/gc).
%% Compat: the legacy operator secret (HMAC, or Bearer on data
%% routes when no data token is configured) is admin-equivalent
%% -- it was full-power before roles existed; the CLI keeps
%% signing with it. With a data token set it still does NOT
%% work as a data-route Bearer (v1.2.1 separation kept).
%% Valid credential, insufficient role -> forbidden (403);
%% missing/invalid credential -> unauthorized (401).
-module(nestd_auth).
-behaviour(gen_server).
-export([start_link/0, sign/6, sign/7, verify/6, verify/7,
         audience/0, secret/0, secret_file/0,
         auth_required/0, data_auth_required/0, authorized/4,
         ensure_nonce_table/0, data_token/0, data_credential/0,
         validate_boot/0, token_equals/2,
         operator_token/0, admin_token/0, role/4, role_of_token/1,
         bearer_role/1,
         required_role/2, role_at_least/2, cli_required_role/1]).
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
operator_token() -> role_token("NESTD_OPERATOR_TOKEN", operator_token).
admin_token() -> role_token("NESTD_ADMIN_TOKEN", admin_token).
role_token(Env, AppEnv) ->
    case os:getenv(Env) of
        false ->
            case application:get_env(nestd, AppEnv, none) of
                none -> none;
                V -> to_bin(V)
            end;
        V -> list_to_binary(V)
    end.
%% role_of_token(Token) -> {ok, Role} | {error, bad_token}
%% Bearer resolution. Operator secret counts only in fallback
%% mode (no data token), matching data_credential/0.
role_of_token(Token) when is_binary(Token) ->
    T = string:trim(Token),
    Candidates = [{admin, admin_token()},
                  {operator, operator_token()},
                  {data, data_token()}] ++
                 case data_token() of
                     none -> [{admin, secret()}];
                     _ -> []
                 end,
    case [R || {R, Cred} <- Candidates, Cred =/= none,
               token_equals(T, Cred)] of
        [Role | _] -> {ok, Role};
        [] -> {error, bad_token}
    end;
role_of_token(_) -> {error, bad_token}.
role_rank(data) -> 1;
role_rank(operator) -> 2;
role_rank(admin) -> 3.
role_at_least(Role, Required) ->
    role_rank(Role) >= role_rank(Required).
%% required_role(Method, Segs) -> data | operator | admin
%% Segs are path segments (binaries). Health/assets are open
%% and never reach here.
required_role(_Method, [<<"metrics">>]) -> operator;
required_role(_Method, [<<"fleet">> | _]) -> operator;
required_role(_Method, [<<"deploy">> | _]) -> operator;
required_role(_Method, [<<"operator">> | _]) -> operator;
required_role(_Method, _Segs) -> data.
%% Destructive operator CLI commands need admin; the rest
%% (version/help/diagnose/alarms/cell send|list|inspect/logs,
%% kv/queue/sql/object, deploy current|list) need operator.
cli_required_role(["backup" | _]) -> admin;
cli_required_role(["deploy", "rollback"]) -> admin;
cli_required_role(["deploy", "prune" | _]) -> admin;
cli_required_role(["deploy", Dir]) when Dir =/= "current",
                                        Dir =/= "list" -> admin;
cli_required_role(["cell", "delete" | _]) -> admin;
cli_required_role(["cell", "gc" | _]) -> admin;
cli_required_role(_) -> operator.
%% role(Headers, Method, Path, Body) -> {ok, Role} | {error, _}
%% Bearer if present, else HMAC against each role credential
%% (only a matching signature consumes the nonce).
%% bearer_role(Headers) -> {ok, Role} | invalid | none.
%% Shared by role/4 and the HTTP header-stage pre-auth so the
%% two can never disagree on what a Bearer credential means.
bearer_role(Headers) ->
    case maps:get(<<"authorization">>, Headers, none) of
        <<"Bearer ", Token/binary>> ->
            case role_of_token(Token) of
                {ok, Role} -> {ok, Role};
                {error, _} -> invalid
            end;
        _ -> none
    end.

role(Headers, Method, Path, Body) ->
    case bearer_role(Headers) of
        {ok, Role} -> {ok, Role};
        invalid -> {error, bad_token};
        none ->
            %% Operator secret deliberately absent: it signs
            %% operator routes only (nestd_http checks it there),
            %% never data routes, when a data token is set.
            Creds = [{admin, admin_token()},
                     {operator, operator_token()},
                     {data, data_token()}] ++
                    case data_token() of
                        none -> [{admin, secret()}];
                        _ -> []
                    end,
            try_hmac([C || C = {_R, Cred} <- Creds, Cred =/= none],
                     Method, Path, Body, Headers)
    end.
try_hmac([], _Method, _Path, _Body, _Headers) ->
    {error, missing_signature};
try_hmac([{Role, Cred} | Rest], Method, Path, Body, Headers) ->
    case verify(Cred, Method, Path, Body, Headers,
                erlang:system_time(second), audience()) of
        ok -> {ok, Role};
        {error, bad_signature} ->
            try_hmac(Rest, Method, Path, Body, Headers);
        {error, _} = E -> E
    end.
token_equals(A, B) when is_binary(A), is_binary(B) ->
    byte_size(A) =:= byte_size(B) andalso crypto:hash_equals(A, B);
token_equals(_, _) -> false.
%% Fail closed at boot: explicit empty/short (<16) operator secret
%% or data token, or data token == operator secret, refuses boot.
%% A generated file secret is 64 hex chars and passes.
validate_boot() ->
    Named = [{operator_secret, secret()},
             {data_token, data_token()},
             {operator_token, operator_token()},
             {admin_token, admin_token()}],
    Checks = [fun() -> check_secret(operator_secret, secret(),
                                     auth_required()) end,
              fun() -> check_role_tokens(Named) end,
              fun() -> check_distinct(Named) end],
    first_error(Checks).
%% Role tokens, when set, must be >=16 chars like the rest.
check_role_tokens(Named) ->
    first_error([fun() -> case V of
                              none -> ok;
                              _ -> check_secret(Name, V, true)
                          end end
                 || {Name, V} <- Named, Name =/= operator_secret]).
%% No two credentials may be equal: a shared value would
%% silently merge roles (data token == admin token etc.).
check_distinct(Named) ->
    Set = [{N, V} || {N, V} <- Named, V =/= none],
    Pairs = [{A, B} || {A, VA} <- Set, {B, VB} <- Set, A < B,
                       token_equals(VA, VB)],
    case Pairs of
        [] -> ok;
        [{data_token, operator_secret} | _] ->
            {error, data_token_equals_operator_secret};
        [{A, B} | _] -> {error, {credentials_must_differ, A, B}}
    end.
check_secret(_Name, _S, false) -> ok;
check_secret(_Name, S, true) when is_binary(S), byte_size(S) >= 16 -> ok;
check_secret(Name, _S, true) -> {error, {secret_too_short, Name, min_16}}.
first_error([]) -> ok;
first_error([F | Rest]) ->
    case F() of ok -> first_error(Rest); {error, _} = E -> E end.
to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> list_to_binary(L);
to_bin(_) -> <<>>.
%% authorized/4 kept for compat: ok for any valid role
%% credential. Route enforcement uses role/4 + required_role/2.
authorized(Headers, Method, Path, Body) ->
    case role(Headers, Method, Path, Body) of
        {ok, _Role} -> ok;
        {error, _} = E -> E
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
    case read_secret_file(Path) of
        {ok, Secret} -> Secret;
        missing -> create_secret_file(Path, 100)
    end.

read_secret_file(Path) ->
    case file:read_file(Path) of
        {ok, Bin} ->
            case string:trim(Bin) of
                <<>> -> missing;
                Secret -> {ok, Secret}
            end;
        _ -> missing
    end.

%% Create empty + chmod 0600 BEFORE any secret bytes land, so
%% the secret is never briefly world-readable. A racing
%% creator may hold the empty file for a moment: wait bounded
%% for its content instead of crashing or using an empty
%% secret.
create_secret_file(Path, 0) ->
    case read_secret_file(Path) of
        {ok, Secret} -> Secret;
        missing -> error({operator_secret_unavailable, Path})
    end;
create_secret_file(Path, Retries) ->
    ok = filelib:ensure_dir(Path),
    case file:open(Path, [write, exclusive, raw, binary]) of
        {ok, Fd} ->
            Secret = hex(crypto:strong_rand_bytes(32)),
            Result = case file:change_mode(Path, 8#600) of
                         ok ->
                             case file:write(Fd, Secret) of
                                 ok -> file:sync(Fd);
                                 {error, _} = E -> E
                             end;
                         {error, _} = E -> E
                     end,
            _ = file:close(Fd),
            case Result of
                ok -> Secret;
                {error, Reason} ->
                    _ = file:delete(Path),
                    error({operator_secret_create_failed, Reason})
            end;
        {error, eexist} ->
            case read_secret_file(Path) of
                {ok, Secret} -> Secret;
                missing ->
                    timer:sleep(10),
                    create_secret_file(Path, Retries - 1)
            end;
        {error, Reason} ->
            error({operator_secret_create_failed, Reason})
    end.

sign(Secret, Method, Path, Body, Timestamp, Nonce) ->
    Payload = payload(Method, Path, Body, Timestamp, Nonce),
    hex(crypto:mac(hmac, sha256, Secret, Payload)).

%% Audience variant (HTTP): the target node id is inside the
%% signed payload, so a request captured on one node cannot
%% be replayed against another node sharing the secret (nonce
%% tables are per-node). Operators MUST give every node a
%% unique node_id -- the default "node1" everywhere makes the
%% audience identical and the protection moot. sign/6 +
%% verify/6 stay for internal peer/fleet signing.
audience() ->
    case nestd_fleet:node_id() of
        B when is_binary(B) -> B;
        L when is_list(L) -> list_to_binary(L);
        A when is_atom(A) -> atom_to_binary(A, utf8)
    end.

sign(Secret, Method, Path, Body, Timestamp, Nonce, Audience) ->
    Payload = payload(Method, Path, Body, Timestamp, Nonce,
                      to_bin(Audience)),
    hex(crypto:mac(hmac, sha256, Secret, Payload)).

verify(Secret, Method, Path, Body, Headers, NowSec) ->
    verify(Secret, Method, Path, Body, Headers, NowSec, none).

verify(Secret, Method, Path, Body, Headers, NowSec, Audience) ->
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
            Expected = case Audience of
                           none -> sign(Secret, Method, Path, Body,
                                        TsInt, Nonce);
                           _ -> sign(Secret, Method, Path, Body,
                                     TsInt, Nonce, Audience)
                       end,
            %% Lazy: nonce is consumed ONLY by a valid signature
            %% (eager arg evaluation would burn it on every
            %% wrong-credential attempt in role/4's HMAC scan).
            if abs(NowSec - TsInt) > ?WINDOW ->
                   {error, stale_timestamp};
               true ->
                   case token_equals(Expected, Sig) of
                       false -> {error, bad_signature};
                       true -> check_nonce(Nonce, NowSec)
                   end
            end
    end.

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

payload(Method, Path, Body, Timestamp, Nonce, Audience) ->
    iolist_to_binary([Method, "\n", Path, "\n",
                      integer_to_binary(Timestamp), "\n", Nonce, "\n",
                      Audience, "\n",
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
