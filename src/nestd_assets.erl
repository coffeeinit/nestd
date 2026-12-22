%% Static assets with content types + path traversal guard.
-module(nestd_assets).
-export([serve/1, content_type/1, root/0]).

root() -> application:get_env(nestd, assets_dir, "assets").

serve(Path) when is_binary(Path) -> serve(binary_to_list(Path));
serve(Path) ->
    Parts = string:split(Path, "/", all),
    case lists:any(fun(P) -> P =:= ".." end, Parts) of
        true -> {error, traversal};
        false ->
            Full = filename:join([root() | [P || P <- Parts, P =/= "", P =/= "."]]),
            case file:read_file(Full) of
                {ok, Bin} -> {ok, content_type(Full), Bin};
                {error, _} -> {error, not_found}
            end
    end.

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
