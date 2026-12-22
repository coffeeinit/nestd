%% Hot code upgrade: load new beam over running code, run
%% code_change on a gen_statem/gen_server, purge old code.
%% Feature-flagged (hot_upgrade).
-module(nestd_hot_upgrade).
-export([load_module/2, purge/1, upgrade_cell/2, check_old/1]).
load_module(Mod, Beam) when is_binary(Beam) ->
    case nestd_features:check(hot_upgrade) of
        {error,_}=E -> E;
        ok ->
            case code:load_binary(Mod, atom_to_list(Mod) ++ ".beam", Beam) of
                {module, Mod} -> {ok, Mod};
                {error, R} -> {error, {load_failed, Mod, R}}
            end
    end.
check_old(Mod) -> erlang:check_old_code(Mod).
purge(Mod) ->
    case nestd_features:check(hot_upgrade) of
        {error,_}=E -> E;
        ok -> {ok, code:purge(Mod)}
    end.
%% Suspend cell, code_change to current nestd_cell code, resume.
upgrade_cell(Pid, Extra) ->
    case nestd_features:check(hot_upgrade) of
        {error,_}=E -> E;
        ok ->
            ok = sys:suspend(Pid),
            Res = (catch sys:change_code(Pid, nestd_cell, "previous", Extra)),
            ok = sys:resume(Pid),
            case Res of ok -> ok; Other -> {error, {code_change_failed, Other}} end
    end.
