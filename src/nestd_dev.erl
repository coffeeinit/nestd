%% Dev watch: poll mtimes, notify pid on change (no external deps).
%% watch_rebuild/3 runs a build fun on change and reports
%% {rebuild_ok, Changed, Result} | {rebuild_failed, Changed, Reason}
%% to the notify pid; changes during a build coalesce into one
%% follow-up rebuild. rebuild_now/1 forces a build.
-module(nestd_dev).
-export([watch/2, watch_rebuild/3, rebuild_now/1, stop/1]).

watch(Paths,Pid) -> spawn(fun()->loop(snapshot(Paths),Paths,Pid) end).
stop(P) -> P ! stop, ok.
rebuild_now(P) -> P ! rebuild_now, ok.

watch_rebuild(Paths, BuildFun, NotifyPid) ->
    spawn(fun() -> rebuild_loop(snapshot(Paths), Paths, BuildFun, NotifyPid) end).

snapshot(Paths) -> [{P,mtime(P)}||P<-Paths].
mtime(P) -> case file:read_file_info(P) of {ok,I} -> {element(2,I),element(6,I)}; _ -> none end.

loop(Old,Paths,Pid) -> receive stop -> ok
    after 200 -> New=snapshot(Paths),
        case New=/=Old of true -> Pid ! {changed,[P||{P,T}<-New,{P2,T2}<-Old,P=:=P2,T=/=T2]};
                          false -> ok end,
        loop(New,Paths,Pid) end.

rebuild_loop(Old, Paths, BuildFun, NotifyPid) ->
    receive
        stop -> ok;
        rebuild_now ->
            run_build(Paths, BuildFun, NotifyPid),
            rebuild_loop(snapshot(Paths), Paths, BuildFun, NotifyPid)
    after 100 ->
        New = snapshot(Paths),
        case New =/= Old of
            false -> rebuild_loop(New, Paths, BuildFun, NotifyPid);
            true ->
                Changed = [P || {P,T} <- New, lists:keyfind(P, 1, Old) =/= {P,T}],
                run_build(Changed, BuildFun, NotifyPid),
                %% Snapshot after the build: edits made during the
                %% build differ from New and trigger one more pass.
                After = snapshot(Paths),
                case After =/= New of
                    true -> self() ! rebuild_now;
                    false -> ok
                end,
                rebuild_loop(After, Paths, BuildFun, NotifyPid)
        end
    end.

run_build(Changed, BuildFun, NotifyPid) ->
    case (catch BuildFun(Changed)) of
        {error, Reason} -> NotifyPid ! {rebuild_failed, Changed, Reason};
        {'EXIT', Reason} -> NotifyPid ! {rebuild_failed, Changed, Reason};
        Result -> NotifyPid ! {rebuild_ok, Changed, Result}
    end.
