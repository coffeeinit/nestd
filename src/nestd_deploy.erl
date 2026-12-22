%% Deploy bundles: tar of app dir into store, generation flip.
%% deploy/current = #{generation, previous, sha256, at_ms}.
%% Failed deploy (missing dir/manifest) keeps old generation.
%% Nodes adopt by reading current_generation/0; rollback flips back.
-module(nestd_deploy).
-export([deploy/1, current/0, current_generation/0, rollback/0,
         fetch_bundle/1, list_generations/0, prune/1]).

deploy(Dir) ->
    Manifest = filename:join(Dir, "nestd.yml"),
    case filelib:is_dir(Dir) andalso filelib:is_regular(Manifest) of
        false -> {error, invalid_bundle};
        true ->
            Files = [F || F <- filelib:wildcard(filename:join(Dir, "**")),
                          filelib:is_regular(F)],
            Tmp = filename:join(os:getenv("TMPDIR", "/tmp"), "nestd-deploy-" ++
                  integer_to_list(erlang:unique_integer([positive])) ++ ".tar"),
            Rel = [{string:prefix(F, Dir ++ "/"), F} || F <- Files],
            case erl_tar:create(Tmp, Rel) of
                ok ->
                    {ok, Bin} = file:read_file(Tmp),
                    file:delete(Tmp),
                    Gen = case current() of
                              {ok, #{generation := G}} -> G + 1;
                              none -> 1
                          end,
                    Prev = case current() of
                               {ok, #{generation := G0}} -> G0;
                               none -> 0
                           end,
                    Sha = hex(crypto:hash(sha256, Bin)),
                    ok = nestd_store:put_binary(
                           "deploy/gen-" ++ integer_to_list(Gen) ++ ".tar", Bin),
                    {ok, _} = nestd_store:put("deploy/current",
                        #{generation => Gen, previous => Prev, sha256 => Sha,
                          at_ms => erlang:system_time(millisecond)}),
                    {ok, Gen};
                {error, Reason} -> {error, {tar_failed, Reason}}
            end
    end.

current() ->
    case nestd_store:get("deploy/current") of
        {ok, _V, Rec} -> {ok, Rec};
        not_found -> none
    end.

current_generation() ->
    case current() of {ok, #{generation := G}} -> G; none -> 0 end.

rollback() ->
    case current() of
        {ok, #{generation := G, previous := P}} when P > 0 ->
            {ok, _} = nestd_store:put("deploy/current",
                #{generation => P, previous => G, sha256 => <<>>,
                  at_ms => erlang:system_time(millisecond)}),
            {ok, P};
        _ -> {error, no_previous}
    end.

fetch_bundle(Gen) ->
    nestd_store:get_binary("deploy/gen-" ++ integer_to_list(Gen) ++ ".tar").

hex(Bin) -> << <<(hex_c(H)), (hex_c(L))>> || <<H:4, L:4>> <= Bin >>.
hex_c(N) when N < 10 -> $0 + N;
hex_c(N) -> $a + N - 10.

%% Generations present in store, ascending.
list_generations() ->
    lists:sort([list_to_integer(N) || K <- nestd_store:list("deploy"),
        case string:prefix(filename:basename(K), "gen-") of
            nomatch -> false;
            Rest -> case string:split(Rest, ".tar") of
                        [N, ""] -> true; _ -> false end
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
