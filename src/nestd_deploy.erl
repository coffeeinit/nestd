%% Deploy bundles: tar of app dir into store, generation flip.
%% deploy/current = #{generation, previous, sha256, at_ms}.
%% Failed deploy (missing dir/manifest) keeps old generation.
%% Nodes adopt by reading current_generation/0; rollback flips back.
-module(nestd_deploy).
-export([deploy/1, current/0, current_generation/0, rollback/0,
         fetch_bundle/1, list_generations/0, prune/1]).

deploy(Dir0) ->
    Dir = normalize_dir(Dir0),
    Manifest = filename:join(Dir, "nestd.yml"),
    case filelib:is_dir(Dir) andalso filelib:is_regular(Manifest) of
        false -> {error, invalid_bundle};
        true -> deploy_bundle(Dir, 20)
    end.
normalize_dir(Dir) ->
    Abs = filename:absname(Dir),
    case string:trim(Abs, trailing, "/") of
        "" -> "/";
        D -> D
    end.
%% Generation flip is CAS: concurrent deploys cannot both claim
%% the same generation; loser retries on the new current.
deploy_bundle(_Dir, 0) -> {error, deploy_contention};
deploy_bundle(Dir, Tries) ->
    Files = [F || F <- filelib:wildcard(filename:join(Dir, "**")),
                  filelib:is_regular(F)],
    Tmp = filename:join(os:getenv("TMPDIR", "/tmp"), "nestd-deploy-" ++
          integer_to_list(erlang:unique_integer([positive])) ++ ".tar"),
    Rel = [{string:prefix(F, Dir ++ "/"), F} || F <- Files],
    case erl_tar:create(Tmp, Rel) of
        ok ->
            {ok, Bin} = file:read_file(Tmp),
            file:delete(Tmp),
            {Expected, Prev} =
                case nestd_store:get("deploy/current") of
                    {ok, V, #{generation := G}} -> {V, G};
                    not_found -> {none, 0};
                    {error, _} = E -> error(E)
                end,
            Gen = Prev + 1,
            Sha = hex(crypto:hash(sha256, Bin)),
            %% Bundle first (immutable gen key; if a racer wrote
            %% the same gen with different bytes, CAS flip below
            %% decides and fetch verifies sha), then CAS flip.
            ok = nestd_store:put_binary(
                   "deploy/gen-" ++ integer_to_list(Gen) ++ ".tar", Bin),
            Rec = #{generation => Gen, previous => Prev, sha256 => Sha,
                    at_ms => erlang:system_time(millisecond)},
            case nestd_store:put_cas("deploy/current", Rec, Expected) of
                {ok, _} -> {ok, Gen};
                {error, conflict} -> deploy_bundle(Dir, Tries - 1)
            end;
        {error, Reason} -> {error, {tar_failed, Reason}}
    end.

current() ->
    case nestd_store:get("deploy/current") of
        {ok, _V, Rec} -> {ok, Rec};
        not_found -> none;
        {error, _} = E -> E
    end.

current_generation() ->
    case current() of {ok, #{generation := G}} -> G; none -> 0 end.

rollback() -> rollback(20).
rollback(0) -> {error, deploy_contention};
rollback(Tries) ->
    case nestd_store:get("deploy/current") of
        {ok, Ver, #{generation := G, previous := P}} when P > 0 ->
            %% Keep the target generation's sha (verify bundle);
            %% never blank it.
            case fetch_bundle(P) of
                {ok, Bin} ->
                    Sha = hex(crypto:hash(sha256, Bin)),
                    Rec = #{generation => P, previous => G,
                            sha256 => Sha,
                            at_ms => erlang:system_time(millisecond)},
                    case nestd_store:put_cas("deploy/current", Rec, Ver) of
                        {ok, _} -> {ok, P};
                        {error, conflict} -> rollback(Tries - 1)
                    end;
                _ -> {error, {previous_bundle_missing, P}}
            end;
        _ -> {error, no_previous}
    end.

%% Fetch verifies sha256 against deploy/current when Gen is the
%% current generation; a swapped/corrupt bundle is typed error.
fetch_bundle(Gen) ->
    case nestd_store:get_binary(
           "deploy/gen-" ++ integer_to_list(Gen) ++ ".tar") of
        {ok, Bin} ->
            case current() of
                {ok, #{generation := Gen, sha256 := Sha}}
                  when Sha =/= <<>> ->
                    case hex(crypto:hash(sha256, Bin)) =:= Sha of
                        true -> {ok, Bin};
                        false -> {error, {bundle_sha_mismatch, Gen}}
                    end;
                _ -> {ok, Bin}
            end;
        Other -> Other
    end.

hex(Bin) -> << <<(hex_c(H)), (hex_c(L))>> || <<H:4, L:4>> <= Bin >>.
hex_c(N) when N < 10 -> $0 + N;
hex_c(N) -> $a + N - 10.

%% Generations present in store, ascending.
list_generations() ->
    lists:sort([list_to_integer(N) || K <- nestd_store:list("deploy"),
        case string:prefix(filename:basename(K), "gen-") of
            nomatch -> false;
            Rest -> case string:split(Rest, ".tar") of
                        [_N, ""] -> true; _ -> false end
        end,
        [N, ""] <- [string:split(string:prefix(filename:basename(K), "gen-"), ".tar")]]).

%% Delete generations older than Keep newest; never current/previous.
prune(Keep) when is_integer(Keep), Keep >= 0 ->
    Gens = list_generations(),
    Protected = case current() of
        {ok, #{generation := G, previous := P}} -> [G, P];
        _ -> [] end,
    Excess = lists:sublist(Gens, max(0, length(Gens) - Keep)),
    Deleted = [G || G <- Excess, not lists:member(G, Protected)],
    [nestd_store:delete("deploy/gen-" ++ integer_to_list(G) ++ ".tar")
     || G <- Deleted],
    {ok, Deleted}.
