-module(nestd_sup).
-behaviour(supervisor).
-export([start_link/0, init/1]).
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).
init([]) ->
    Base = [nestd_telemetry, nestd_auth, nestd_fleet, nestd_router,
            nestd_queue, nestd_workflow, nestd_cron, nestd_pubsub,
            nestd_waker, nestd_container, nestd_kv_fast,
            nestd_js_worker, nestd_python_worker, nestd_http, nestd_ws],
    %% Extras: started only when their feature flag is on.
    Extras = [{pg, nestd_pg}, {cache, nestd_cache},
              {backpressure, nestd_backpressure},
              {breaker, nestd_breaker}, {ratelimit, nestd_ratelimit},
              {tracing, nestd_trace}],
    %% TLS termination only when fully configured (partial
    %% config already failed boot in nestd_app).
    Tls = case nestd_tls:config() of
              {ok, _} -> [child(nestd_tls)];
              _ -> []
          end,
    Children = [child(M) || M <- Base] ++ Tls ++
               [child(M) || {F, M} <- Extras, nestd_features:enabled(F)],
    {ok, {{one_for_one, 5, 10}, Children}}.
child(M) -> #{id => M, start => {M, start_link, []}, restart => permanent}.
