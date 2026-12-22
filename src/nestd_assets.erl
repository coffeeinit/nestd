%% Static assets with content types + path traversal guard.
-module(nestd_assets).
-export([serve/1, content_type/1, root/0]).

root() -> application:get_env(nestd, assets_dir, "assets").

serve(Path) when is_binary(Path) -> serve(binary_to_list(Path));
serve(Path) ->
    Parts = [P || P <- string:split(Path, "/", all), P =/= ""],
    Bad = lists:any(fun(P) -> P =:= ".." orelse P =:= "." orelse
                              hd(P) =:= $. orelse
                              lists:member($\\, P) end, Parts),
    case Bad of
        true -> {error, traversal};
        false ->
            Root = filename:absname(root()),
            Full = filename:join([Root | Parts]),
            case inside_root(Root, Full) andalso
                 not has_symlink(Root, Parts) of
                false -> {error, traversal};
                true ->
                    case file:read_file(Full) of
                        {ok, Bin} -> {ok, content_type(Full), Bin};
                        {error, _} -> {error, not_found}
                    end
            end
    end.
inside_root(Root, Full) ->
    Full =:= Root orelse lists:prefix(Root ++ "/", Full).
%% Any symlink component (incl. final file) is refused: assets
%% must be real files under the root.
has_symlink(Root, Parts) ->
    {_Cur, Found} =
        lists:foldl(
          fun(P, {Cur, Acc}) ->
              Next = filename:join(Cur, P),
              IsLink = case file:read_link_info(Next) of
                           {ok, Info} -> element(3, Info) =:= symlink;
                           _ -> false
                       end,
              {Next, Acc orelse IsLink}
          end, {Root, false}, Parts),
    Found.

content_type(Path) ->
    case filename:extension(Path) of
        ".html" -> <<"text/html">>;
        ".css" -> <<"text/css">>;
        ".js" -> <<"text/javascript">>;
        ".json" -> <<"application/json">>;
        ".png" -> <<"image/png">>;
        ".jpg" -> <<"image/jpeg">>;
        ".svg" -> <<"image/svg+xml">>;
        ".txt" -> <<"text/plain">>;
        ".wasm" -> <<"application/wasm">>;
        _ -> <<"application/octet-stream">>
    end.
