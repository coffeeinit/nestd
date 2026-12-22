%% Self-hosted control plane, OFF by default. Nothing starts,
%% enrols, or phones home unless explicitly enabled:
%%   application:set_env(nestd, control_enabled, true), or
%%   nestd_control:start_link(#{enabled => true, secret => S}).
%% When enabled it is purely local: node enrolment, presence
%% heartbeats, remote deploy push (desired generation written to
%% the store for the node to adopt), and credential rotation
%% with a grace window for the old secret. No external calls.
-module(nestd_control).
-behaviour(gen_server).
-export([enabled/0, start_link/0, start_link/1, stop/0,
         enrol/2, heartbeat/2, presence/0, presence/1, nodes/0,
         push_deploy/1, push_deploy/2, desired_generation/1,
         rotate_secret/0, rotate_secret/1, rotate_secret/2,
         verify_secret/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

enabled() -> application:get_env(nestd, control_enabled, false) =:= true.

start_link() -> start_link(#{}).
start_link(Opts) ->
    case maps:get(enabled, Opts, enabled()) of
        true -> gen_server:start_link({local, ?MODULE}, ?MODULE, Opts, []);
        false -> {error, control_disabled}
    end.

stop() ->
    case whereis(?MODULE) of
        undefined -> {error, control_disabled};
        _ -> gen_server:stop(?MODULE)
    end.

enrol(Node, Secret) -> call({enrol, Node, Secret}).
heartbeat(Node, Secret) -> call({heartbeat, Node, Secret}).
presence() -> call(presence).
presence(Node) -> call({presence, Node}).
nodes() ->
    case presence() of
        {ok, List} -> {ok, [maps:get(node, P) || P <- List]};
        E -> E
    end.
%% Push current deploy generation (nestd_deploy) to a node, or
%% an explicit generation. Stored at
%% control/nodes/<node>/desired_generation for node adoption.
push_deploy(Node) -> push_deploy(Node, nestd_deploy:current_generation()).
push_deploy(Node, Generation) -> call({push_deploy, Node, Generation}).
desired_generation(Node) ->
    case nestd_store:get("control/nodes/" ++ Node ++
                           "/desired_generation") of
        {ok, _V, #{generation := G}} -> {ok, G};
        not_found -> none
    end.
rotate_secret() -> rotate_secret(new_secret(), default_grace()).
rotate_secret(New) -> rotate_secret(New, default_grace()).
rotate_secret(New, GraceMs) -> call({rotate_secret, New, GraceMs}).
verify_secret(Secret) -> call({verify_secret, Secret}).

default_grace() ->
    application:get_env(nestd, control_rotation_grace_ms, 60000).
new_secret() ->
    hex(crypto:strong_rand_bytes(24)).

call(Msg) ->
    case whereis(?MODULE) of
        undefined -> {error, control_disabled};
        _ -> gen_server:call(?MODULE, Msg)
    end.

init(Opts) ->
    Secret = maps:get(secret, Opts,
                      application:get_env(nestd, control_secret,
                                          new_secret())),
    {ok, #{secret => to_bin(Secret), previous => none,
           grace_until_ms => 0, nodes => #{},
           heartbeat_timeout_ms =>
               maps:get(heartbeat_timeout_ms, Opts, 30000)}}.

handle_call({enrol, Node, Secret}, _From, S) ->
    case check_secret(S, Secret) of
        ok ->
            Now = now_ms(),
            Nodes = maps:get(nodes, S),
            Rec = #{node => Node, enrolled_at_ms => Now,
                    last_seen_ms => Now, desired_generation => none},
            {reply, ok, S#{nodes := Nodes#{Node => Rec}}};
        {error, _} = E -> {reply, E, S}
    end;
handle_call({heartbeat, Node, Secret}, _From, S) ->
    case check_secret(S, Secret) of
        ok ->
            Nodes = maps:get(nodes, S),
            case maps:get(Node, Nodes, none) of
                none -> {reply, {error, not_enrolled}, S};
                Rec ->
                    Rec2 = Rec#{last_seen_ms := now_ms()},
                    {reply, ok, S#{nodes := Nodes#{Node := Rec2}}}
            end;
        {error, _} = E -> {reply, E, S}
    end;
handle_call(presence, _From, S) ->
    {reply, {ok, [presence_rec(S, R) ||
                  R <- maps:values(maps:get(nodes, S))]}, S};
handle_call({presence, Node}, _From, S) ->
    case maps:get(Node, maps:get(nodes, S), none) of
        none -> {reply, {error, not_enrolled}, S};
        Rec -> {reply, {ok, presence_rec(S, Rec)}, S}
    end;
handle_call({push_deploy, Node, Generation}, _From, S) ->
    Nodes = maps:get(nodes, S),
    case maps:get(Node, Nodes, none) of
        none -> {reply, {error, not_enrolled}, S};
        Rec ->
            {ok, _} = nestd_store:put(
                "control/nodes/" ++ Node ++ "/desired_generation",
                #{generation => Generation, node => Node,
                  pushed_at_ms => now_ms()}),
            Rec2 = Rec#{desired_generation := Generation},
            {reply, {ok, Generation},
             S#{nodes := Nodes#{Node := Rec2}}}
    end;
handle_call({rotate_secret, New, GraceMs}, _From, S) ->
    S2 = S#{previous := maps:get(secret, S),
            secret := to_bin(New),
            grace_until_ms := now_ms() + GraceMs},
    {reply, {ok, to_bin(New)}, S2};
handle_call({verify_secret, Secret}, _From, S) ->
    {reply, check_secret(S, Secret), S};
handle_call(_, _From, S) -> {reply, {error, unknown_call}, S}.

handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.

presence_rec(S, Rec) ->
    Age = now_ms() - maps:get(last_seen_ms, Rec),
    Rec#{online => Age =< maps:get(heartbeat_timeout_ms, S),
         age_ms => Age}.

%% Current secret always; previous only inside grace window.
check_secret(S, Secret) ->
    Bin = to_bin(Secret),
    Current = maps:get(secret, S),
    Previous = maps:get(previous, S),
    if Bin =:= Current -> ok;
       Previous =/= none andalso Bin =:= Previous ->
           case now_ms() =< maps:get(grace_until_ms, S) of
               true -> ok;
               false -> {error, secret_rotated}
           end;
       true -> {error, bad_secret}
    end.

to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> list_to_binary(L).

now_ms() -> erlang:system_time(millisecond).
hex(Bin) -> << <<(hex_c(H)), (hex_c(L))>> || <<H:4, L:4>> <= Bin >>.
hex_c(N) when N < 10 -> $0 + N;
hex_c(N) -> $a + N - 10.
