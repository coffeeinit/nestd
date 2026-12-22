%% Secret store with rotation. Values are AES-256-GCM encrypted
%% at rest when a key is configured (app env secret_store_key or
%% OS env NESTD_SECRET_KEY; key material is SHA-256 derived).
%% Without a key values are stored plain and metadata says
%% encrypted=false -- configure a key for real use.
%% rotate/2 keeps the previous version verifiable during a grace
%% window until expire_previous/1. Updates use store CAS retry.
%% Legacy AAD migration: ciphertext written before name+version
%% AAD binding (AAD <<"nestd-secret">>) stays readable; the
%% first successful read (get/get_previous/verify) re-encrypts
%% it in place under the bound AAD, same version/value, and
%% migrate_legacy/0 sweeps every entry at once.
-module(nestd_secrets).
-compile({no_auto_import, [get/1, put/2]}).
-export([put/2, get/1, rotate/2, get_previous/1, verify/2,
         expire_previous/1, delete/1, list/0, diagnose/0,
         migrate_legacy/0]).

key() -> "secrets/state".

put(Name, Value) ->
    case {valid_name(Name), valid_value(Value), key_material()} of
        {false, _, _} -> {error, {invalid_secret_name, Name}};
        {_, false, _} -> {error, invalid_secret_value};
        {_, _, empty} -> {error, empty_secret_key};
        _ ->
            update(fun(M) ->
                case maps:get(Name, M, none) of
                    none ->
                        {M#{Name => entry(Name, Value, 1, none)},
                         {ok, 1}};
                    Old ->
                        case valid_entry(Old) of
                            true ->
                                V = maps:get(version, Old),
                                {M#{Name :=
                                        entry(Name, Value, V + 1,
                                              Old)},
                                 {ok, V + 1}};
                            false ->
                                {M, {error,
                                     {corrupt_secret_entry, Name}}}
                        end
                end
            end)
    end.
valid_name(Name) when is_binary(Name) ->
    byte_size(Name) > 0 andalso byte_size(Name) =< 256 andalso
    binary:match(Name, <<0>>) =:= nomatch;
valid_name(Name) when is_list(Name) ->
    Name =/= "" andalso length(Name) =< 256 andalso
    lists:all(fun(C) -> is_integer(C) andalso C > 0 andalso
                        C < 256 end, Name);
valid_name(_) -> false.
valid_value(Value) when is_binary(Value) -> true;
valid_value(Value) when is_list(Value) ->
    lists:all(fun(C) -> is_integer(C) andalso C >= 0 andalso
                        C < 256 end, Value);
valid_value(_) -> false.
%% Entry shape: version, stored value tuple, previous chain.
valid_entry(#{version := V, value := Stored} = E)
  when is_integer(V), V > 0 ->
    valid_stored(Stored) andalso
    case maps:get(previous, E, none) of
        none -> true;
        Prev -> valid_entry(Prev)
    end;
valid_entry(_) -> false.
valid_stored({plain, Bin}) -> is_binary(Bin);
valid_stored({aes_gcm, IV, Tag, Cipher}) ->
    is_binary(IV) andalso is_binary(Tag) andalso is_binary(Cipher);
valid_stored(_) -> false.
%% diagnose() -> #{encrypted, count, entries, legacy_aad}
%% (never values; legacy_aad counts current+previous entries
%% still on the pre-binding AAD, 0 when no key is configured).
diagnose() ->
    case list() of
        {error, _} = E -> E;
        Entries ->
            #{encrypted => key_material() =/= none andalso
                           key_material() =/= empty,
              count => length(Entries),
              entries => Entries,
              legacy_aad => legacy_count()}
    end.

legacy_count() ->
    case key_material() of
        none -> 0;
        empty -> 0;
        _ ->
            case load() of
                {ok, M} ->
                    lists:sum(
                      [legacy_in_entry(Name, E)
                       || {Name, E} <- maps:to_list(M),
                          valid_entry(E)]);
                {error, _} -> 0
            end
    end.
legacy_in_entry(Name, E) ->
    Cur = is_legacy(Name, maps:get(version, E), maps:get(value, E)),
    Prev = case maps:get(previous, E, none) of
               none -> 0;
               P -> is_legacy(Name, maps:get(version, P),
                              maps:get(value, P))
           end,
    Cur + Prev.
%% Legacy iff bound AAD fails but legacy AAD decrypts.
is_legacy(Name, Version, {aes_gcm, IV, Tag, Cipher}) ->
    Key = derived_key(),
    case crypto:crypto_one_time_aead(aes_256_gcm, Key, IV, Cipher,
                                     aad(Name, Version), Tag, false) of
        error ->
            case crypto:crypto_one_time_aead(
                   aes_256_gcm, Key, IV, Cipher,
                   legacy_aad(), Tag, false) of
                error -> 0;
                _ -> 1
            end;
        _ -> 0
    end;
is_legacy(_Name, _Version, _Other) -> 0.

%% migrate_legacy() -> {ok, MigratedCount} | {error, Reason}
%% Re-encrypt every legacy-AAD current/previous entry under
%% its bound name+version AAD (same version and value, fresh
%% IV). Idempotent: a second run migrates 0. Entries that do
%% not decrypt under either AAD are left untouched (typed
%% decrypt_failed on read, as before).
migrate_legacy() ->
    case key_material() of
        none -> {error, secret_key_not_configured};
        empty -> {error, empty_secret_key};
        _ ->
            case load() of
                {error, _} = E -> E;
                {ok, M} -> migrate_all(maps:keys(M))
            end
    end.
migrate_all(Names) ->
    Results = [migrate_entry(Name) || Name <- Names],
    case [E || {error, _} = E <- Results] of
        [E | _] -> E;
        [] -> {ok, lists:sum([N || {ok, N} <- Results])}
    end.
migrate_entry(Name) ->
    update(fun(M) ->
        case maps:get(Name, M, none) of
            none -> {M, {ok, 0}};
            E ->
                case valid_entry(E) of
                    false ->
                        {M, {error, {corrupt_secret_entry, Name}}};
                    true -> migrate_valid_entry(Name, M, E)
                end
        end
    end).
migrate_valid_entry(Name, M, E) ->
    {E2, N} = migrate_slots(Name, E),
    case N of
        0 -> {M, {ok, 0}};
        _ -> {M#{Name := E2}, {ok, N}}
    end.
migrate_slots(Name, E) ->
    {Cur, N1} = migrate_slot(Name, maps:get(version, E),
                             maps:get(value, E)),
    {Prev, N2} = case maps:get(previous, E, none) of
                     none -> {none, 0};
                     P ->
                         {V, N} = migrate_slot(
                                    Name, maps:get(version, P),
                                    maps:get(value, P)),
                         {P#{value := V}, N}
                 end,
    {E#{value := Cur, previous := Prev}, N1 + N2}.
migrate_slot(Name, Version, Stored) ->
    case decrypt2(Name, Version, Stored) of
        {ok, Bin, legacy} -> {encrypt(Name, Version, Bin), 1};
        _ -> {Stored, 0}
    end.

rotate(Name, NewValue) -> put(Name, NewValue).

%% get(Name) -> {ok, Value, Version} | not_found
get(Name) ->
    case entry_of(Name) of
        {error, _} = Err -> Err;
        none -> not_found;
        E -> case decrypt2(Name, maps:get(version, E),
                           maps:get(value, E)) of
                 {ok, V, legacy} ->
                     _ = (catch migrate_entry(Name)),
                     {ok, V, maps:get(version, E)};
                 {ok, V, _} -> {ok, V, maps:get(version, E)};
                 {error, _} = Err -> Err
             end
    end.

get_previous(Name) ->
    case entry_of(Name) of
        {error, _} = Err -> Err;
        #{previous := Prev} when Prev =/= none ->
            case decrypt2(Name, maps:get(version, Prev),
                          maps:get(value, Prev)) of
                {ok, V, legacy} ->
                    _ = (catch migrate_entry(Name)),
                    {ok, V, maps:get(version, Prev)};
                {ok, V, _} -> {ok, V, maps:get(version, Prev)};
                {error, _} = Err -> Err
            end;
        _ -> not_found
    end.

%% verify(Name, Candidate) -> current | previous | invalid | not_found
verify(Name, Candidate) ->
    case get(Name) of
        not_found -> not_found;
        {error, _} = Err -> Err;
        {ok, Current, _} ->
            case same(Current, Candidate) of
                true -> current;
                false ->
                    case get_previous(Name) of
                        {error, _} = Err -> Err;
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
            E ->
                case valid_entry(E) of
                    true -> {M#{Name := E#{previous := none}}, ok};
                    false ->
                        {M, {error, {corrupt_secret_entry, Name}}}
                end
        end
    end).

delete(Name) ->
    update(fun(M) -> {maps:remove(Name, M), ok} end).

%% list() -> [{Name, Version, Encrypted}] | {error, _}
%% Never values. Corrupt state/entry is a typed error.
list() ->
    case load() of
        {error, _} = E -> E;
        {ok, M} ->
            Entries = lists:sort(maps:to_list(M)),
            case [Name || {Name, E} <- Entries,
                          not valid_entry(E)] of
                [Name | _] -> {error, {corrupt_secret_entry, Name}};
                [] ->
                    [{Name, maps:get(version, E),
                      maps:get(encrypted, E, false)}
                     || {Name, E} <- Entries]
            end
    end.

entry(Name, Value, Version, Previous) ->
    #{value => encrypt(Name, Version, Value), version => Version,
      previous => Previous,
      encrypted => key_material() =/= none,
      rotated_at_ms => erlang:system_time(millisecond)}.

entry_of(Name) ->
    case load() of
        {error, _} = E -> E;
        {ok, M} ->
            case maps:get(Name, M, none) of
                none -> none;
                E ->
                    case valid_entry(E) of
                        true -> E;
                        false ->
                            {error, {corrupt_secret_entry, Name}}
                    end
            end
    end.
%% load() -> {ok, Map} | {error, _}: corrupt state (garbage
%% bytes or wrong shape) is typed, never a badmap crash, and
%% update/1 below never overwrites it.
load() ->
    case nestd_store:get(key()) of
        {ok, _V, M} when is_map(M) -> {ok, M};
        {ok, _V, _Other} -> {error, {corrupt, key()}};
        not_found -> {ok, #{}};
        {error, _} = E -> E
    end.

update(Fun) -> update(Fun, 200).
update(_Fun, 0) -> {error, contention};
update(Fun, Tries) ->
    case nestd_store:get(key()) of
        {error, _} = E -> E;
        Result ->
            {Expected, M} = case Result of
                                {ok, V, Map} when is_map(Map) ->
                                    {V, Map};
                                {ok, _V, _Other} ->
                                    {corrupt, corrupt};
                                not_found -> {none, #{}}
                            end,
            case Expected of
                corrupt -> {error, {corrupt, key()}};
                _ ->
                    {M2, Outcome} = Fun(M),
                    case M2 =:= M of
                        true -> Outcome;
                        false ->
                            case nestd_store:put_cas(
                                   key(), M2, Expected) of
                                {ok, _} -> Outcome;
                                {error, conflict} ->
                                    timer:sleep(rand:uniform(10)),
                                    update(Fun, Tries - 1);
                                {error, _} = E -> E
                            end
                    end
            end
    end.

key_material() ->
    Raw = case application:get_env(nestd, secret_store_key, none) of
              none ->
                  case os:getenv("NESTD_SECRET_KEY") of
                      false -> none;
                      V -> V
                  end;
              V -> V
          end,
    case Raw of
        none -> none;
        <<>> -> empty;
        "" -> empty;
        B when is_binary(B) -> B;
        L when is_list(L) -> list_to_binary(L);
        _ -> empty
    end.

derived_key() -> crypto:hash(sha256, key_material()).

aad(Name, Version) ->
    iolist_to_binary(["nestd-secret:", Name, ":",
                      integer_to_binary(Version)]).

encrypt(Name, Version, Value) ->
    Bin = iolist_to_binary([Value]),
    case key_material() of
        none -> {plain, Bin};
        _ ->
            IV = crypto:strong_rand_bytes(12),
            {Cipher, Tag} = crypto:crypto_one_time_aead(
                              aes_256_gcm, derived_key(), IV, Bin,
                              aad(Name, Version), 16, true),
            {aes_gcm, IV, Tag, Cipher}
    end.

legacy_aad() -> <<"nestd-secret">>.

%% Typed decrypt errors. Plain entries are refused once a key is
%% configured (no silent downgrade). Legacy AAD (pre-binding,
%% <<"nestd-secret">>) decrypts tagged `legacy` so callers
%% re-encrypt under the bound AAD; new writes always bind
%% name+version. A legacy ciphertext copied to another
%% name/version still decrypts until migrated -- migration on
%% first read closes that window entry by entry.
decrypt2(_Name, _Version, {plain, Bin}) ->
    case key_material() of
        none -> {ok, Bin, plain};
        empty -> {error, empty_secret_key};
        _ -> {error, plain_secret_refused_key_configured}
    end;
decrypt2(Name, Version, {aes_gcm, IV, Tag, Cipher}) ->
    case key_material() of
        none -> {error, secret_key_not_configured};
        empty -> {error, empty_secret_key};
        _ ->
            case crypto:crypto_one_time_aead(
                   aes_256_gcm, derived_key(), IV, Cipher,
                   aad(Name, Version), Tag, false) of
                error ->
                    case crypto:crypto_one_time_aead(
                           aes_256_gcm, derived_key(), IV, Cipher,
                           legacy_aad(), Tag, false) of
                        error -> {error, decrypt_failed};
                        Bin -> {ok, Bin, legacy}
                    end;
                Bin -> {ok, Bin, bound}
            end
    end;
decrypt2(_, _, _) -> {error, corrupt_secret_entry}.

%% Compare via hashes so length/content timing does not leak.
same(A, B) ->
    crypto:hash(sha256, iolist_to_binary([A])) =:=
        crypto:hash(sha256, iolist_to_binary([B])).
