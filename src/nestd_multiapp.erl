%% Multi-app isolation: store keys apps/<app>/..., router keys
%% {App,Class,Id}. Same cell id in two apps is fully independent.
-module(nestd_multiapp).
-export([send/4, get_state/3, key_prefix/1, list_apps/0]).

send(App, Class, Id, Msg) -> nestd_router:send(App, Class, Id, Msg).
get_state(App, Class, Id) -> nestd_router:get_state(App, Class, Id).
key_prefix(App) -> "apps/" ++ App.
list_apps() ->
    Keys = nestd_store:list("apps"),
    lists:usort([hd(string:split(string:prefix(K, "apps/"), "/"))
                 || K <- Keys, string:prefix(K, "apps/") =/= nomatch]).
