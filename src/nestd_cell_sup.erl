%% Per-cell supervision with restart strategy from cell config:
%%   restart => permanent | transient | temporary
%%   strategy => one_for_one | one_for_all | rest_for_one
%%   intensity/period => supervisor restart budget
%% Config via start_link(App, Class, Id, Config) or app env
%% cell_supervision = #{Class => Config} / default map.
%%
%% The router starts one of these per resident cell (flaw 11):
%% transient (default) restarts an abnormal crash from persisted
%% state and never restarts a planned stop (idle, shed,
%% self-fence); the router terminates this supervisor when the
%% cell planned-stops, so a dormant cell leaves no supervisor
%% process behind. permanent cells restart on any stop except an
%% explicit router shed/delete, which stops this supervisor.
%% Config key router_register => true makes the cell notify
%% nestd_router {cell_up, Key, Pid} after each (re)activation so
%% the restarted pid becomes the routed pid.
-module(nestd_cell_sup).
-behaviour(supervisor).
-export([start_link/2, start_link/3, start_link/4, config_for/1,
         child_spec/3, child_spec/4]).
-export([init/1]).

start_link(Class, Id) -> start_link(Class, Id, config_for(Class)).
start_link(Class, Id, Config) ->
    start_link("default", Class, Id, Config).
start_link(App, Class, Id, Config) ->
    case nestd_features:check(supervision) of
        ok -> supervisor:start_link(?MODULE, {App, Class, Id, Config});
        {error, _} = E -> E
    end.

config_for(Class) ->
    Env = application:get_env(nestd, cell_supervision, #{}),
    Base = #{restart => transient, strategy => one_for_one,
             intensity => 5, period => 10},
    case Env of
        M when is_map(M) ->
            maps:merge(Base, maps:get(Class, M, maps:get(default, M, #{})));
        _ -> Base
    end.

child_spec(Class, Id, Config) ->
    child_spec("default", Class, Id, Config).
child_spec(App, Class, Id, Config) ->
    Opts = #{router_register =>
                 maps:get(router_register, Config, false)},
    #{id => {nestd_cell, App, Class, Id},
      start => {nestd_cell, start_link, [App, Class, Id, Opts]},
      restart => maps:get(restart, Config, transient),
      type => worker}.

init({App, Class, Id, Config}) ->
    Strategy = maps:get(strategy, Config, one_for_one),
    Flags = #{strategy => Strategy,
              intensity => maps:get(intensity, Config, 5),
              period => maps:get(period, Config, 10)},
    {ok, {Flags, [child_spec(App, Class, Id, Config)]}}.
