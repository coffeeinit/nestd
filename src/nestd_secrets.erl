%% Secret store with rotation. Values are AES-256-GCM encrypted
%% at rest when a key is configured (app env secret_store_key or
%% OS env NESTD_SECRET_KEY; key material is SHA-256 derived).
%% Without a key values are stored plain and metadata says
%% encrypted=false -- configure a key for real use.
%% rotate/2 keeps the previous version verifiable during a grace
%% window until expire_previous/1. Updates use store CAS retry.
-module(nestd_secrets).
-compile({no_auto_import, [get/1, put/2]}).
-export([put/2, get/1, rotate/2, get_previous/1, verify/2,
         expire_previous/1, delete/1, list/0]).

key() -> "secrets/state".

put(Name, Value) ->
    update(fun(M) ->
        case maps:get(Name, M, none) of
            none -> {M#{Name => entry(Value, 1, none)}, {ok, 1}};
            #{version := V} = Old ->
                {M#{Name := entry(Value, V + 1, Old)}, {ok, V + 1}}
        end
    end).

rotate(Name, NewValue) -> put(Name, NewValue).

%% get(Name) -> {ok, Value, Version} | not_found
get(Name) ->
    case entry_of(Name) of
        none -> not_found;
        E -> {ok, decrypt(maps:get(value, E)), maps:get(version, E)}
    end.

get_previous(Name) ->
    case entry_of(Name) of
        #{previous := Prev} when Prev =/= none ->
            {ok, decrypt(maps:get(value, Prev)), maps:get(version, Prev)};
        _ -> not_found
    end.

%% verify(Name, Candidate) -> current | previous | invalid | not_found
verify(Name, Candidate) ->
    case get(Name) of
        not_found -> not_found;
        {ok, Current, _} ->
            case same(Current, Candidate) of
                true -> current;
                false ->
                    case get_previous(Name) of
                        {ok, Prev, _} ->
                            case same(Prev, Candidate) of
                                true -> previous;
                                false -> invalid
                            end;
                        not_found -> invalid
                    end
            end
    end.

expire_previous(Name) ->
    update(fun(M) ->
        case maps:get(Name, M, none) of
            none -> {M, {error, not_found}};
            E -> {M#{Name := E#{previous := none}}, ok}
        end
    end).

delete(Name) ->
    update(fun(M) -> {maps:remove(Name, M), ok} end).

%% list() -> [{Name, Version, Encrypted}] -- never values.
list() ->
    [{Name, maps:get(version, E), maps:get(encrypted, E, false)}
     || {Name, E} <- lists:sort(maps:to_list(load()))].

entry(Value, Version, Previous) ->
    #{value => encrypt(Value), version => Version, previous => Previous,
      encrypted => key_material() =/= none,
      rotated_at_ms => erlang:system_time(millisecond)}.

entry_of(Name) -> maps:get(Name, load(), none).
load() ->
    case nestd_store:get(key()) of
        {ok, _V, M} -> M;
        not_found -> #{}
    end.

update(Fun) -> update(Fun, 50).
update(_Fun, 0) -> {error, contention};
update(Fun, Tries) ->
    {Expected, M} = case nestd_store:get(key()) of
                        {ok, V, Map} -> {V, Map};
                        not_found -> {none, #{}}
                    end,
    {M2, Result} = Fun(M),
    case M2 =:= M of
        true -> Result;
        false ->
            case nestd_store:put_cas(key(), M2, Expected) of
                {ok, _} -> Result;
                {error, conflict} -> update(Fun, Tries - 1)
            end
    end.

key_material() ->
    case application:get_env(nestd, secret_store_key, none) of
        none ->
            case os:getenv("NESTD_SECRET_KEY") of
                false -> none;
                V -> V
            end;
        V -> V
    end.

derived_key() -> crypto:hash(sha256, iolist_to_binary([key_material()])).

encrypt(Value) ->
    Bin = iolist_to_binary([Value]),
    case key_material() of
        none -> {plain, Bin};
        _ ->
            IV = crypto:strong_rand_bytes(12),
            {Cipher, Tag} = crypto:crypto_one_time_aead(
                              aes_256_gcm, derived_key(), IV, Bin,
                              <<"nestd-secret">>, 16, true),
            {aes_gcm, IV, Tag, Cipher}
    end.

decrypt({plain, Bin}) -> Bin;
decrypt({aes_gcm, IV, Tag, Cipher}) ->
    crypto:crypto_one_time_aead(aes_256_gcm, derived_key(), IV, Cipher,
                                <<"nestd-secret">>, Tag, false).

%% Compare via hashes so length/content timing does not leak.
same(A, B) ->
    crypto:hash(sha256, iolist_to_binary([A])) =:=
        crypto:hash(sha256, iolist_to_binary([B])).
