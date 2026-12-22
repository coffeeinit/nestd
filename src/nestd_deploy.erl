%% Deploy bundles: tar of app dir into store, generation flip.
%% deploy/current = #{generation, previous, sha256, bundle,
%% previous_sha256, previous_bundle, at_ms}.
%% Bundles are immutable sha-suffixed keys
%% (deploy/gen-<N>-<sha256>.tar) plus a winner-written
%% deploy/gen-<N>.meta record, so concurrent deploys racing for
%% one generation can never overwrite each other's bundle, and
%% fetch/rollback verify the sha of ANY generation, not just
%% the current one (SEP-C). Legacy deploy/gen-<N>.tar bundles
%% remain fetchable (tar-validated when no sha is recorded).
%% Failed deploy (missing dir/manifest, symlink escaping the
%% bundle, corrupt current record) keeps the old generation
%% and returns a typed error.
-module(nestd_deploy).
-export([deploy/1, current/0, current_generation/0, rollback/0,
         fetch_bundle/1, list_generations/0, prune/1]).

deploy(Dir0) when is_binary(Dir0) -> deploy(binary_to_list(Dir0));
deploy(Dir0) when is_list(Dir0) ->
    Dir = normalize_dir(Dir0),
    Manifest = filename:join(Dir, "nestd.yml"),
    case filelib:is_dir(Dir) andalso filelib:is_regular(Manifest) of
        false -> {error, invalid_bundle};
        true ->
            case collect_files(Dir) of
                {ok, Files} -> deploy_bundle(Dir, Files, 50);
                {error, _} = E -> E
            end
    end;
deploy(_) -> {error, invalid_bundle}.

normalize_dir(Dir) ->
    Abs = filename:absname(Dir),
    case string:trim(Abs, trailing, "/") of
        "" -> "/";
        D -> D
    end.

%% Walk the bundle ourselves: hidden files included, symlinks
%% refused (a link inside the tar would escape on extraction),
%% non-regular files refused.
collect_files(Dir) -> collect_files(Dir, Dir, []).
collect_files(Root, Dir, Acc) ->
    case file:list_dir(Dir) of
        {error, Reason} -> {error, {bundle_read, Reason}};
        {ok, Names} ->
            lists:foldl(
              fun(_Name, {error, _} = E) -> E;
                 (Name, {ok, Files}) ->
                      Path = filename:join(Dir, Name),
                      Rel = string:prefix(Path, Root ++ "/"),
                      case file:read_link_info(Path) of
                          {ok, Info} ->
                              case element(3, Info) of
                                  symlink ->
                                      {error,
                                       {symlink_in_bundle, Rel}};
                                  directory ->
                                      collect_files(Root, Path, Files);
                                  regular -> {ok, [Path | Files]};
                                  _ ->
                                      {error,
                                       {unsupported_bundle_file, Rel}}
                              end;
                          {error, Reason} ->
                              {error, {bundle_read, Reason}}
                      end
              end, {ok, Acc}, lists:sort(Names))
    end.

%% Generation flip is CAS: concurrent deploys cannot both claim
%% the same generation; the loser retries on the new current.
%% Its orphaned sha-suffixed bundle is harmless (prune removes
%% every variant of a deleted generation).
deploy_bundle(_Dir, _Files, 0) -> {error, deploy_contention};
deploy_bundle(Dir, Files, Tries) ->
    Tmp = filename:join(os:getenv("TMPDIR", "/tmp"), "nestd-deploy-" ++
          integer_to_list(erlang:unique_integer([positive])) ++ ".tar"),
    Rel = [{string:prefix(F, Dir ++ "/"), F} || F <- Files],
    case erl_tar:create(Tmp, Rel) of
        {error, Reason} -> {error, {tar_failed, Reason}};
        ok ->
            {ok, Bin} = file:read_file(Tmp),
            file:delete(Tmp),
            case current_record() of
                {error, _} = E -> E;
                {Expected, Prev, PrevSha, PrevBundle} ->
                    Gen = Prev + 1,
                    Sha = hex(crypto:hash(sha256, Bin)),
                    Bundle = bundle_key(Gen, Sha),
                    case nestd_store:put_binary(Bundle, Bin) of
                        {error, _} = E -> E;
                        ok ->
                            Rec = #{generation => Gen,
                                    previous => Prev,
                                    sha256 => Sha,
                                    bundle => Bundle,
                                    previous_sha256 => PrevSha,
                                    previous_bundle => PrevBundle,
                                    at_ms =>
                                        erlang:system_time(millisecond)},
                            case nestd_store:put_cas(
                                   "deploy/current", Rec, Expected) of
                                {ok, _} ->
                                    _ = nestd_store:put(
                                          meta_key(Gen),
                                          #{generation => Gen,
                                            sha256 => Sha,
                                            bundle => Bundle}),
                                    {ok, Gen};
                                {error, conflict} ->
                                    timer:sleep(5 + rand:uniform(20)),
                                    deploy_bundle(Dir, Files,
                                                  Tries - 1);
                                {error, _} = E -> E
                            end
                    end
            end
    end.

%% {ExpectedVersion, Generation, Sha, Bundle} of the current
%% record, or a typed corrupt error (never a crash, never a
%% silent overwrite of a corrupt record).
current_record() ->
    case nestd_store:get("deploy/current") of
        not_found -> {none, 0, none, none};
        {ok, Ver, Rec} ->
            case valid_current(Rec) of
                true ->
                    {Ver, maps:get(generation, Rec),
                     maps:get(sha256, Rec, none),
                     maps:get(bundle, Rec, none)};
                false -> {error, {corrupt, "deploy/current"}}
            end;
        {error, _} = E -> E
    end.
valid_current(#{generation := G}) when is_integer(G), G >= 0 -> true;
valid_current(_) -> false.

current() ->
    case nestd_store:get("deploy/current") of
        {ok, _V, Rec} ->
            case valid_current(Rec) of
                true -> {ok, Rec};
                false -> {error, {corrupt, "deploy/current"}}
            end;
        not_found -> none;
        {error, _} = E -> E
    end.

current_generation() ->
    case current() of
        {ok, #{generation := G}} -> G;
        _ -> 0
    end.

rollback() -> rollback(50).
rollback(0) -> {error, deploy_contention};
rollback(Tries) ->
    case nestd_store:get("deploy/current") of
        {ok, Ver, Rec = #{generation := G, previous := P}}
          when is_integer(P), P > 0 ->
            case fetch_bundle(P) of
                {ok, Bin} ->
                    case valid_tar(Bin) of
                        false ->
                            {error, {previous_bundle_corrupt, P}};
                        true ->
                            Sha = hex(crypto:hash(sha256, Bin)),
                            PrevSha = maps:get(previous_sha256, Rec,
                                               none),
                            case PrevSha =:= none orelse
                                 PrevSha =:= Sha of
                                false ->
                                    {error,
                                     {bundle_sha_mismatch, P}};
                                true ->
                                    New = #{generation => P,
                                            previous => G,
                                            sha256 => Sha,
                                            bundle =>
                                                bundle_of(P, Rec),
                                            previous_sha256 =>
                                                maps:get(sha256, Rec,
                                                         none),
                                            previous_bundle =>
                                                maps:get(bundle, Rec,
                                                         none),
                                            at_ms =>
                                                erlang:system_time(
                                                  millisecond)},
                                    case nestd_store:put_cas(
                                           "deploy/current", New,
                                           Ver) of
                                        {ok, _} -> {ok, P};
                                        {error, conflict} ->
                                            timer:sleep(
                                              5 + rand:uniform(20)),
                                            rollback(Tries - 1);
                                        {error, _} = E -> E
                                    end
                            end
                    end;
                {error, _} = E -> E;
                not_found -> {error, {previous_bundle_missing, P}}
            end;
        {ok, _Ver, Rec} ->
            case valid_current(Rec) of
                true -> {error, no_previous};
                false -> {error, {corrupt, "deploy/current"}}
            end;
        not_found -> {error, no_previous};
        {error, _} = E -> E
    end.

bundle_key(Gen, Sha) ->
    "deploy/gen-" ++ integer_to_list(Gen) ++ "-" ++
    binary_to_list(Sha) ++ ".tar".
meta_key(Gen) -> "deploy/gen-" ++ integer_to_list(Gen) ++ ".meta".
legacy_key(Gen) -> "deploy/gen-" ++ integer_to_list(Gen) ++ ".tar".

%% The store key for generation Gen's bundle, from the current
%% record's previous_bundle, else metadata, else legacy/variant.
bundle_of(Gen, Rec) ->
    case maps:get(previous_bundle, Rec, none) of
        none ->
            case nestd_store:get(meta_key(Gen)) of
                {ok, _V, #{bundle := B}} -> B;
                _ -> legacy_key(Gen)
            end;
        B -> B
    end.

%% Fetch verifies sha256 for every generation that has one
%% recorded (current record, metadata, or the sha embedded in
%% the bundle key); legacy bundles without a sha are
%% tar-validated. Corrupt/swapped bytes are a typed error.
fetch_bundle(Gen) when is_integer(Gen), Gen > 0 ->
    case bundle_candidate(Gen) of
        {ok, Key, Sha} ->
            case nestd_store:get_binary(Key) of
                {ok, Bin} -> verify_bundle(Gen, Bin, Sha);
                Other -> Other
            end;
        {error, _} = E -> E;
        not_found -> not_found
    end;
fetch_bundle(Gen) -> {error, {invalid_generation, Gen}}.

verify_bundle(Gen, Bin, none) ->
    case valid_tar(Bin) of
        true -> {ok, Bin};
        false -> {error, {bundle_corrupt, Gen}}
    end;
verify_bundle(Gen, Bin, Sha) ->
    case hex(crypto:hash(sha256, Bin)) =:= Sha of
        true -> {ok, Bin};
        false -> {error, {bundle_sha_mismatch, Gen}}
    end.

bundle_candidate(Gen) ->
    case current() of
        {ok, #{generation := Gen} = Rec} ->
            {ok, maps:get(bundle, Rec, legacy_key(Gen)),
             maps:get(sha256, Rec, none)};
        _ ->
            case nestd_store:get(meta_key(Gen)) of
                {ok, _V, #{bundle := B, sha256 := Sha}} ->
                    {ok, B, Sha};
                _ -> variant_candidate(Gen)
            end
    end.
variant_candidate(Gen) ->
    Keys = bundle_keys(Gen),
    Legacy = legacy_key(Gen),
    case lists:member(Legacy, Keys) of
        true -> {ok, Legacy, none};
        false ->
            case Keys of
                [] -> not_found;
                [Key] ->
                    Sha = list_to_binary(
                            string:prefix(
                              string:trim(
                                filename:basename(Key), trailing,
                                ".tar"),
                              "gen-" ++ integer_to_list(Gen) ++ "-")),
                    {ok, Key, Sha};
                _ -> {error, {ambiguous_bundle, Gen}}
            end
    end.
bundle_keys(Gen) ->
    Prefix = "deploy/gen-" ++ integer_to_list(Gen),
    [K || K <- nestd_store:list("deploy"),
          K =:= Prefix ++ ".tar" orelse
          (lists:prefix(Prefix ++ "-", K) andalso
           lists:suffix(".tar", K))].

valid_tar(Bin) ->
    Tmp = filename:join(os:getenv("TMPDIR", "/tmp"),
                        "nestd-deploy-check-" ++
                        integer_to_list(
                          erlang:unique_integer([positive])) ++ ".tar"),
    ok = file:write_file(Tmp, Bin),
    Result = erl_tar:table(Tmp),
    file:delete(Tmp),
    case Result of {ok, [_ | _]} -> true; _ -> false end.

hex(Bin) -> << <<(hex_c(H)), (hex_c(L))>> || <<H:4, L:4>> <= Bin >>.
hex_c(N) when N < 10 -> $0 + N;
hex_c(N) -> $a + N - 10.

%% Generations present in store, ascending (legacy and
%% sha-suffixed bundle keys; metadata records excluded).
list_generations() ->
    lists:usort(
      [Gen || K <- nestd_store:list("deploy"),
              Gen <- [parse_gen_key(filename:basename(K))],
              Gen =/= none]).
parse_gen_key(Name) ->
    case string:prefix(Name, "gen-") of
        nomatch -> none;
        Rest ->
            case string:split(Rest, ".tar") of
                [Num, ""] ->
                    case string:split(Num, "-") of
                        [N] -> parse_gen_num(N);
                        [N, Sha] when length(Sha) =:= 64 ->
                            parse_gen_num(N);
                        _ -> none
                    end;
                _ -> none
            end
    end.
parse_gen_num(N) ->
    case (catch list_to_integer(N)) of
        I when is_integer(I), I > 0 ->
            case integer_to_list(I) =:= N of
                true -> I;
                false -> none
            end;
        _ -> none
    end.

%% Delete generations older than Keep newest; never
%% current/previous. Every bundle variant + metadata goes.
prune(Keep) when is_integer(Keep), Keep >= 0 ->
    Gens = list_generations(),
    Protected = case current() of
        {ok, #{generation := G, previous := P}} -> [G, P];
        _ -> [] end,
    Excess = lists:sublist(Gens, max(0, length(Gens) - Keep)),
    Deleted = [G || G <- Excess, not lists:member(G, Protected)],
    [begin
         [nestd_store:delete(K) || K <- bundle_keys(G)],
         nestd_store:delete(meta_key(G))
     end || G <- Deleted],
    {ok, Deleted};
prune(Keep) -> {error, {invalid_keep, Keep}}.
