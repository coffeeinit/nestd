%% Per-cell supervision with restart strategy from cell config:
%%   restart => permanent | transient | temporary
%%   strategy => one_for_one | one_for_all | rest_for_one
%%   intensity/period => supervisor restart budget
%% Config via start_link(Class, Id, Config) or app env
%% cell_supervision = #{Class => Config} / default map.
-module(nestd_cell_sup).
-behaviour(supervisor).
-export([start_link/2, start_link/3, config_for/1, child_spec/3]).
-export([init/1]).
start_link(Class, Id) -> start_link(Class, Id, config_for(Class)).
start_link(Class, Id, Config) ->
    case nestd_features:check(supervision) of
        ok -> supervisor:start_link(?MODULE, {Class, Id, Config});
        {error,_}=E -> E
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
    #{id => {nestd_cell, Class, Id},
      start => {nestd_cell, start_link, [Class, Id]},
      restart => maps:get(restart, Config, transient),
      type => worker}.
init({Class, Id, Config}) ->
    Strategy = maps:get(strategy, Config, one_for_one),
    Flags = #{strategy => Strategy,
              intensity => maps:get(intensity, Config, 5),
              period => maps:get(period, Config, 10)},
    {ok, {Flags, [child_spec(Class, Id, Config)]}}.
