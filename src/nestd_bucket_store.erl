%% Bucket-backed store over nestd_s3 conditional writes.
%% Values are Erlang terms; CAS condition is none (must not
%% exist, If-None-Match: *) or {etag, ETag} (If-Match). A clean
%% 412 surfaces as {error, conflict}; timeouts/5xx stay
%% {error, ambiguous, _} so callers reconcile instead of
%% blind-retrying a claim.
-module(nestd_bucket_store).
-export([claim/4, put_cas/4, get/2, delete/2, diagnose/1]).

%% Stored values are capped at the default max_body_bytes;
%% compressed ETF is rejected outright (it expands far beyond
%% its stored size) and decode is [safe] (no new atoms/funs).
-define(MAX_STORED_BYTES, 67108864).

%% claim(Cfg, Key, Value, none | {etag, ETag})
%%   -> {ok, ETag} | {error, conflict} | {error, ambiguous, _}
claim(Cfg, Key, Value, Condition) ->
    case nestd_s3:put_conditional(Cfg, Key, term_to_binary(Value),
                                    Condition) of
        {applied, ETag} -> {ok, ETag};
        conflict -> {error, conflict};
        {error, ambiguous, R} -> {error, ambiguous, R};
        Other -> {error, ambiguous, {unexpected, Other}}
    end.

put_cas(Cfg, Key, Value, Condition) -> claim(Cfg, Key, Value, Condition).

%% get(Cfg, Key) -> {ok, ETag, Value} | not_found | {error,_,_}
get(Cfg, Key) ->
    case nestd_s3:get(Cfg, Key) of
        {ok, ETag, Body} ->
            case decode_stored(Body) of
                {ok, Value} -> {ok, ETag, Value};
                error -> {error, {corrupt_value, Key}}
            end;
        Other -> Other
    end.

delete(Cfg, Key) -> nestd_s3:delete(Cfg, Key).

decode_stored(Body) when byte_size(Body) > ?MAX_STORED_BYTES ->
    error;
decode_stored(<<131, 80, _/binary>>) -> error;
decode_stored(Body) ->
    try {ok, binary_to_term(Body, [safe])}
    catch _:_ -> error
    end.

%% Full probe of the conditional-write contract fleet safety
%% depends on, against a throwaway key (always cleaned up):
%% create-if-absent applies, second create conflicts, read-back
%% matches, If-Match with the current ETag applies, If-Match
%% with the stale ETag conflicts, delete removes. Any step
%% deviating is {error, {conditional_writes_not_honoured, Step,
%% Result}}; ambiguous transport errors stay ambiguous so a
%% flaky network is not misreported as a broken bucket.
%% -> {ok, conditional_writes_honoured} | {error, _}
diagnose(Cfg) ->
    Key = "probe/nestd-diagnose-" ++
          integer_to_list(erlang:system_time(microsecond)) ++ "-" ++
          integer_to_list(erlang:unique_integer([positive])),
    Steps = [create, create_conflict, read_back, cas_current,
             cas_stale, delete, gone],
    Result = run_diagnose(Cfg, Key, Steps, #{}),
    _ = delete(Cfg, Key),
    Result.

run_diagnose(_Cfg, _Key, [], _Ctx) ->
    {ok, conditional_writes_honoured};
run_diagnose(Cfg, Key, [Step | Rest], Ctx) ->
    case diagnose_step(Step, Cfg, Key, Ctx) of
        {ok, Ctx2} -> run_diagnose(Cfg, Key, Rest, Ctx2);
        {fail, {error, ambiguous, _} = E} -> E;
        {fail, Other} ->
            {error, {conditional_writes_not_honoured, Step, Other}}
    end.

diagnose_step(create, Cfg, Key, Ctx) ->
    case claim(Cfg, Key, #{probe => 1}, none) of
        {ok, ETag} when is_list(ETag) -> {ok, Ctx#{etag1 => ETag}};
        {ok, Other} -> {fail, {error, {missing_etag, Other}}};
        E -> {fail, E}
    end;
diagnose_step(create_conflict, Cfg, Key, Ctx) ->
    case claim(Cfg, Key, #{probe => 2}, none) of
        {error, conflict} -> {ok, Ctx};
        E -> {fail, E}
    end;
diagnose_step(read_back, Cfg, Key, Ctx = #{etag1 := ETag}) ->
    case get(Cfg, Key) of
        {ok, ETag, #{probe := 1}} -> {ok, Ctx};
        E -> {fail, E}
    end;
diagnose_step(cas_current, Cfg, Key, Ctx = #{etag1 := ETag}) ->
    case put_cas(Cfg, Key, #{probe => 2}, {etag, ETag}) of
        {ok, ETag2} when is_list(ETag2), ETag2 =/= ETag ->
            {ok, Ctx#{etag2 => ETag2}};
        {ok, Same} -> {fail, {error, {etag_not_changed, Same}}};
        E -> {fail, E}
    end;
diagnose_step(cas_stale, Cfg, Key, Ctx = #{etag1 := ETag}) ->
    case put_cas(Cfg, Key, #{probe => 3}, {etag, ETag}) of
        {error, conflict} -> {ok, Ctx};
        E -> {fail, E}
    end;
diagnose_step(delete, Cfg, Key, Ctx) ->
    case delete(Cfg, Key) of
        ok -> {ok, Ctx};
        E -> {fail, E}
    end;
diagnose_step(gone, Cfg, Key, Ctx) ->
    case get(Cfg, Key) of
        not_found -> {ok, Ctx};
        E -> {fail, E}
    end.
