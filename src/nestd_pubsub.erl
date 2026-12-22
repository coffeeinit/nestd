%% PubSub + presence over pg process groups (OTP built-in).
-module(nestd_pubsub).
-behaviour(gen_server).
-export([start_link/0, subscribe/1, unsubscribe/1, publish/2, presence/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
%% Idempotent: a duplicate subscribe must not duplicate the
%% pid in presence or double-deliver every publish. Only the
%% subscribing pid itself can join itself, so check-then-join
%% here cannot race another joiner for the same pid.
subscribe(Topic) ->
    case lists:member(self(), presence(Topic)) of
        true -> ok;
        false -> pg:join(nestd_pubsub_scope, {topic, Topic}, self()), ok
    end.
unsubscribe(Topic) -> pg:leave(nestd_pubsub_scope, {topic, Topic}, self()), ok.
publish(Topic, Msg) ->
    Members = pg:get_members(nestd_pubsub_scope, {topic, Topic}),
    [P ! {nestd_pubsub, Topic, Msg} || P <- Members],
    {ok, length(Members)}.
presence(Topic) -> pg:get_members(nestd_pubsub_scope, {topic, Topic}).

init([]) ->
    {ok, _} = pg:start_link(nestd_pubsub_scope),
    {ok, #{}}.
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.
