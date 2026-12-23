%% Fleet fleet coordination over the store (bucket in fleet mode,
%% local store single-host). Bucket/store CAS + epoch is authority;
%% Erlang distribution is transport only, never ownership.
%% Node lease: nodes/<node>/lease {node, expires_ms, ttl_ms}, renew
%% at ttl/3. Lease lost (CAS conflict on renew) = self-fence: stop
%% accepting and exit {shutdown, self_fenced}; supervisor restarts.
%% Cell ownership: cells/<class>/<id>/own {node, epoch, expires_ms}.
%%
%% Store backend (v0.5 slice B): app env store_backend = local
%% (default, nestd_store directory CAS) | bucket (nestd_bucket_store
%% conditional PUTs). Install from nestd.yml-shaped config with
%% apply_config/1 (store_backend: bucket + bucket_endpoint/bucket/
%% bucket_access/bucket_secret[/bucket_region], parsed by
%% nestd_config:store_backend_config/1) or directly with
%% configure_backend/1. Every lease/ownership/state read+CAS below
%% goes through s_get/s_put_cas/s_put, so bucket mode makes the
%% bucket the ownership authority and the output-gate proof
%% (gate_opts/4, write_state_proven/5) a bucket re-read. CAS
%% versions are opaque: integer locally, ETag string in bucket
%% mode; callers only hand them back. Ambiguous bucket results
%% ({error, ambiguous, _}: timeout/5xx) propagate typed, never
%% blind-retried into a second claim.
-module(nestd_fleet).
-behaviour(gen_server).
-export([start_link/0, start_link/1, accepting/0, lease_status/0,
         claim_cell/3, claim_cell/4, claim_cell_ttl/4, owner/2, owner/3,
         release_cell/3,
         acquire_lease/2, renew_lease/2, renew_lease/3,
         force_expire_lease/1,
         force_expire_cell/2, node_id/0,
         write_state_guarded/4, read_state_guarded/2,
         write_state_guarded_app/5, read_state_guarded_app/3,
         read_snapshot_app/3, read_watermark_app/3,
         write_delta_guarded_app/7, read_delta_app/5,
         delete_deltas_app/5, delete_cell_keys_app/3,
         renew_cell/4, store_get/1, store_put_cas/3, store_delete/1,
         state_key/3,
         backend/0, configure_backend/1, apply_config/1,
         diagnose_backend/0, gate_opts/4, write_state_proven/5]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

node_id() -> application:get_env(nestd, node_id, "node1").
now_ms() -> erlang:system_time(millisecond).

%% --- backend selection -------------------------------------------
%% backend() -> local | {bucket, Cfg}
backend() ->
    case application:get_env(nestd, store_backend, local) of
        bucket -> {bucket, application:get_env(nestd, bucket_cfg, #{})};
        _ -> local
    end.

%% configure_backend(local | {bucket, Cfg}) -> {ok, Backend} | {error,_}
%% Validates before installing; a bad config changes nothing.
configure_backend(local) ->
    application:set_env(nestd, store_backend, local, [{persistent, true}]),
    {ok, local};
configure_backend({bucket, Cfg}) ->
    case validate_bucket_cfg(Cfg) of
        {ok, Norm} ->
            application:set_env(nestd, store_backend, bucket,
                                [{persistent, true}]),
            application:set_env(nestd, bucket_cfg, Norm,
                                [{persistent, true}]),
            {ok, {bucket, Norm}};
        {error, _} = E -> E
    end;
configure_backend(Other) -> {error, {invalid_store_backend, Other}}.

validate_bucket_cfg(Cfg) when is_map(Cfg) ->
    Required = [endpoint, bucket, access, secret],
    Norm = maps:from_list(
             [{K, to_list(maps:get(K, Cfg, ""))} || K <- Required] ++
             [{region, to_list(maps:get(region, Cfg, "us-east-1"))}]),
    Missing = [K || K <- Required, maps:get(K, Norm) =:= ""],
    case Missing of
        [] -> {ok, Norm};
        _ -> {error, {missing_bucket_config, Missing}}
    end;
validate_bucket_cfg(_) -> {error, {missing_bucket_config, not_a_map}}.

to_list(V) when is_list(V) -> V;
to_list(V) when is_binary(V) -> binary_to_list(V);
to_list(_) -> "".

%% apply_config(CfgMap) -> {ok, Backend} | {error, _}
%% CfgMap is nestd.yml-shaped (string keys/values, e.g. from
%% nestd_config:load_strict/1). Also installs store_dir/node_id
%% when present. On error the previous backend stays installed.
apply_config(Cfg) when is_map(Cfg) ->
    case nestd_config:store_backend_config(Cfg) of
        {ok, Backend} ->
            case configure_backend(Backend) of
                {ok, _} = Ok ->
                    maybe_set_env(store_dir, maps:get("store_dir", Cfg, none)),
                    maybe_set_env(node_id, maps:get("node_id", Cfg, none)),
                    Ok;
                {error, _} = E -> E
            end;
        {error, _} = E -> E
    end;
apply_config(_) -> {error, {invalid_config, not_a_map}}.

maybe_set_env(_Key, none) -> ok;
maybe_set_env(_Key, "") -> ok;
maybe_set_env(Key, Value) ->
    application:set_env(nestd, Key, Value, [{persistent, true}]), ok.

%% Probe the installed backend's conditional-write contract.
%% -> {ok, local_cas_honoured | conditional_writes_honoured} | {error,_}
diagnose_backend() ->
    case backend() of
        {bucket, Cfg} -> nestd_bucket_store:diagnose(Cfg);
        local ->
            Key = "probe/nestd-fleet-diagnose-" ++
                  integer_to_list(erlang:unique_integer([positive])),
            R1 = s_put_cas(Key, #{probe => 1}, none),
            R2 = s_put_cas(Key, #{probe => 2}, none),
            _ = nestd_store:delete(Key),
            case {R1, R2} of
                {{ok, _}, {error, conflict}} -> {ok, local_cas_honoured};
                _ -> {error, {conditional_writes_not_honoured, R1, R2}}
            end
    end.

%% --- backend store dispatch --------------------------------------
%% s_get(Key) -> {ok, Version, Value} | not_found | {error, _}
%% s_put_cas(Key, Value, none | Version)
%%   -> {ok, NewVersion} | {error, conflict} | {error, _}
%% Version is opaque (integer local, ETag string bucket).
s_get(Key) ->
    case backend() of
        local -> nestd_store:get(Key);
        {bucket, Cfg} ->
            case validate_bucket_cfg(Cfg) of
                {ok, Norm} -> nestd_bucket_store:get(Norm, Key);
                {error, _} = E -> E
            end
    end.

s_put_cas(Key, Value, Expected) ->
    case backend() of
        local -> nestd_store:put_cas(Key, Value, Expected);
        {bucket, Cfg} ->
            case {validate_bucket_cfg(Cfg), Expected} of
                {{ok, Norm}, none} ->
                    nestd_bucket_store:put_cas(Norm, Key, Value, none);
                {{ok, Norm}, ETag} when is_list(ETag) ->
                    nestd_bucket_store:put_cas(Norm, Key, Value,
                                               {etag, ETag});
                {{ok, _}, Other} ->
                    {error, {invalid_cas_version, Other}};
                {{error, _} = E, _} -> E
            end
    end.

%% Unconditional put with the same semantics as nestd_store:put/2.
%% Bucket mode is read+CAS with bounded retry on conflict;
%% ambiguous results propagate (caller reconciles).
s_put(Key, Value) -> s_put(Key, Value, 5).
s_put(_Key, _Value, 0) -> {error, conflict};
s_put(Key, Value, Attempts) ->
    case backend() of
        local -> nestd_store:put(Key, Value);
        {bucket, _} ->
            Expected = case s_get(Key) of
                           not_found -> {ok, none};
                           {ok, Ver, _} -> {ok, Ver};
                           {error, _} = E -> E
                       end,
            case Expected of
                {error, _} = Err -> Err;
                {ok, Exp} ->
                    case s_put_cas(Key, Value, Exp) of
                        {error, conflict} ->
                            s_put(Key, Value, Attempts - 1);
                        Other -> Other
                    end
            end
    end.

start_link() -> start_link(#{}).
start_link(Opts) -> gen_server:start_link({local, ?MODULE}, ?MODULE, Opts, []).
accepting() -> gen_server:call(?MODULE, accepting).
lease_status() -> gen_server:call(?MODULE, lease_status).

init(Opts) ->
    Node = maps:get(node, Opts, node_id()),
    Ttl = maps:get(ttl_ms, Opts, application:get_env(nestd, lease_ttl_ms, 10000)),
    case acquire_lease(Node, Ttl) of
        {ok, Ver} ->
            erlang:send_after(max(10, Ttl div 3), self(), renew),
            {ok, #{node => Node, ttl => Ttl, version => Ver, fenced => false}};
        {error, Reason} ->
            %% Fenced at init is not terminal: retry acquiring
            %% so the node recovers when the lease frees/expires
            %% instead of staying fenced until a manual restart.
            erlang:send_after(max(10, Ttl div 3), self(), renew),
            {ok, #{node => Node, ttl => Ttl, version => none,
                   fenced => true, reason => Reason}}
    end.

handle_call(accepting, _From, S) -> {reply, not maps:get(fenced, S), S};
handle_call(lease_status, _From, S) ->
    {reply, maps:with([node, ttl, version, fenced], S), S};
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(renew, S = #{node := Node, ttl := Ttl,
                          version := Ver, fenced := Fenced}) ->
    %% Version-checked renew: if another incarnation of this
    %% node id took the lease over, our version is stale and
    %% we self-fence instead of renewing over the successor.
    Result = case Fenced of
                 true -> acquire_lease(Node, Ttl);
                 false -> renew_lease(Node, Ttl, Ver)
             end,
    case Result of
        {ok, Ver2} ->
            erlang:send_after(max(10, Ttl div 3), self(), renew),
            {noreply, S#{version := Ver2, fenced := false,
                         renew_retries => 0}};
        {error, _} when Fenced ->
            erlang:send_after(max(10, Ttl div 3), self(), renew),
            {noreply, S};
        {error, Reason} when Reason =:= lease_held;
                              Reason =:= lease_lost;
                              Reason =:= lease_expired;
                              Reason =:= conflict ->
            %% Self-fence: lease lost, another node may own our cells.
            {stop, {shutdown, self_fenced}, S#{fenced := true}};
        {error, _Transient} ->
            %% Store contention is not lease loss. Retry fast;
            %% bounded by the lease TTL so a dead store still
            %% fences us before a successor can safely take over.
            Retries = maps:get(renew_retries, S, 0) + 1,
            case Retries * 250 < Ttl of
                true ->
                    erlang:send_after(250, self(), renew),
                    {noreply, S#{renew_retries => Retries}};
                false ->
                    {stop, {shutdown, self_fenced},
                     S#{fenced := true}}
            end
    end;
handle_info(_, S) -> {noreply, S}.

lease_key(Node) -> "nodes/" ++ Node ++ "/lease".

valid_lease(#{node := Node, expires_ms := Exp})
  when is_list(Node), is_integer(Exp) -> true;
valid_lease(_) -> false.
valid_owner(#{node := Node, epoch := Epoch, expires_ms := Exp})
  when is_list(Node), is_integer(Epoch), Epoch > 0,
       is_integer(Exp) -> true;
valid_owner(_) -> false.

acquire_lease(Node, Ttl) ->
    Now = now_ms(),
    Rec = #{node => Node, expires_ms => Now + Ttl, ttl_ms => Ttl},
    case s_get(lease_key(Node)) of
        not_found -> s_put_cas(lease_key(Node), Rec, none);
        {ok, Ver, Existing} ->
            case valid_lease(Existing) of
                false -> {error, {corrupt_lease, Node}};
                true ->
                    Exp = maps:get(expires_ms, Existing),
                    Owner = maps:get(node, Existing),
                    if Exp =< Now ->
                           s_put_cas(lease_key(Node), Rec, Ver);
                       Owner =:= Node ->
                           s_put_cas(lease_key(Node), Rec, Ver);
                       true -> {error, lease_held}
                    end
            end;
        {error, _} = E -> E
    end.

%% Renew only succeeds if the record is still ours, unexpired,
%% and (renew_lease/3) still at the version we acquired: an
%% expired lease is never resurrected by renew, and a successor
%% incarnation of the same node id fences the old one.
renew_lease(Node, Ttl) -> renew_lease(Node, Ttl, any).
renew_lease(Node, Ttl, ExpectedVer) ->
    Now = now_ms(),
    case s_get(lease_key(Node)) of
        {ok, Ver, Existing} ->
            case valid_lease(Existing) of
                false -> {error, {corrupt_lease, Node}};
                true ->
                    Exp = maps:get(expires_ms, Existing),
                    Owner = maps:get(node, Existing),
                    if Owner =/= Node -> {error, lease_lost};
                       Exp =< Now -> {error, lease_expired};
                       ExpectedVer =/= any andalso
                       ExpectedVer =/= Ver ->
                           {error, lease_lost};
                       true ->
                           Rec = #{node => Node,
                                   expires_ms => Now + Ttl,
                                   ttl_ms => Ttl},
                           s_put_cas(lease_key(Node), Rec, Ver)
                    end
            end;
        {error, _} = E -> E;
        _ -> {error, lease_lost}
    end.

force_expire_lease(Node) ->
    case s_get(lease_key(Node)) of
        {ok, Ver, Rec} ->
            case valid_lease(Rec) of
                true ->
                    s_put_cas(lease_key(Node),
                              Rec#{expires_ms := 0}, Ver);
                false -> {error, {corrupt_lease, Node}}
            end;
        not_found -> {error, not_found};
        {error, _} = E -> E
    end.

own_key(Class, Id) -> "cells/" ++ Class ++ "/" ++ Id ++ "/own".
own_key(App, Class, Id) ->
    "apps/" ++ App ++ "/cells/" ++ Class ++ "/" ++ Id ++ "/own".

%% Claim TTL must match renew_cell/schedule_renew
%% (lease_ttl_ms): a hardcoded shorter claim expires before
%% the first scheduled renew and the cell self-fences.
claim_cell(Class, Id, Node) ->
    claim(own_key(Class, Id), Node, lease_ttl()).
claim_cell(App, Class, Id, Node) ->
    claim(own_key(App, Class, Id), Node, lease_ttl()).
lease_ttl() -> application:get_env(nestd, lease_ttl_ms, 10000).
%% Short-TTL claim (fault-injection tests, fast takeover drills).
claim_cell_ttl(Class, Id, Node, TtlMs) ->
    claim(own_key(Class, Id), Node, TtlMs).
%% Renew only if we still own exactly this epoch; else self-fence
%% signal for the resident cell (router/cell renew at TTL/3).
renew_cell(App, Class, Id, Epoch) ->
    Node = node_id(),
    Ttl = lease_ttl(),
    Key = case App of
              "default" -> own_key(Class, Id);
              _ -> own_key(App, Class, Id)
          end,
    case s_get(Key) of
        {ok, Ver, #{node := Node, epoch := Epoch}} ->
            Rec = #{node => Node, epoch => Epoch,
                    expires_ms => now_ms() + Ttl},
            case s_put_cas(Key, Rec, Ver) of
                {ok, _} -> ok;
                {error, conflict} -> {error, ownership_lost};
                {error, _} = E -> E
            end;
        {ok, _, Rec} ->
            case valid_owner(Rec) of
                true ->
                    {error, {owned_by, maps:get(node, Rec),
                             maps:get(epoch, Rec)}};
                false -> {error, {corrupt_owner, Key}}
            end;
        not_found -> {error, no_owner};
        {error, _} = E -> E
    end.
%% Backend store ops for fleet-wide records (waker hints/lease):
%% bucket mode goes to the bucket, never the local dir.
store_get(Key) -> s_get(Key).
store_put_cas(Key, Value, Expected) -> s_put_cas(Key, Value, Expected).
store_delete(Key) ->
    case backend() of
        local -> nestd_store:delete(Key);
        {bucket, Cfg} ->
            case validate_bucket_cfg(Cfg) of
                {ok, Norm} -> nestd_bucket_store:delete(Norm, Key);
                {error, _} = E -> E
            end
    end.

%% Exactly one winner: CAS on version, epoch increments on takeover,
%% never resets. Same-node reclaim renews, epoch unchanged.
%% Conflict retries are bounded; ambiguous backend errors surface.
claim(Key, Node, Ttl) -> claim(Key, Node, Ttl, 200).
claim(_Key, _Node, _Ttl, 0) -> {error, conflict};
claim(Key, Node, Ttl, Attempts) ->
    Now = now_ms(),
    case s_get(Key) of
        not_found ->
            Rec = #{node => Node, epoch => 1, expires_ms => Now + Ttl},
            case s_put_cas(Key, Rec, none) of
                {ok, _} -> {ok, 1};
                {error, conflict} -> claim_retry(Key, Node, Ttl, Attempts);
                {error, _} = E -> E
            end;
        {ok, Ver, #{epoch := Epoch, expires_ms := Exp}} when Exp =< Now ->
            %% Expired ownership (even our own) bumps epoch: the old
            %% incarnation is fenced, never silently resumed.
            Rec = #{node => Node, epoch => Epoch + 1, expires_ms => Now + Ttl},
            case s_put_cas(Key, Rec, Ver) of
                {ok, _} -> {ok, Epoch + 1};
                {error, conflict} -> claim_retry(Key, Node, Ttl, Attempts);
                {error, {store_lock_timeout, _}} ->
                    claim_retry(Key, Node, Ttl, Attempts);
                {error, _} = E -> E
            end;
        {ok, Ver, #{node := Node, epoch := Epoch,
                    expires_ms := Exp}} ->
            %% Already ours with plenty of TTL left: reclaim is
            %% a read, not a CAS write. 500 same-node reclaims
            %% must not serialise on the per-key lock (SEP-C).
            case Exp > Now + Ttl div 2 of
                true -> {ok, Epoch};
                false ->
                    Rec = #{node => Node, epoch => Epoch,
                            expires_ms => Now + Ttl},
                    case s_put_cas(Key, Rec, Ver) of
                        {ok, _} -> {ok, Epoch};
                        {error, conflict} ->
                            claim_retry(Key, Node, Ttl, Attempts);
                        {error, {store_lock_timeout, _}} ->
                            claim_retry(Key, Node, Ttl, Attempts);
                        {error, _} = E -> E
                    end
            end;
        {ok, _Ver, Rec} ->
            case valid_owner(Rec) of
                true ->
                    {error, {owned_by, maps:get(node, Rec),
                             maps:get(epoch, Rec)}};
                false -> {error, {corrupt_owner, Key}}
            end;
        {error, _} = E -> E
    end.
%% Jittered retry: 500 claimants must not exhaust attempts or
%% thundering-herd the per-key CAS lock in lockstep.
claim_retry(Key, Node, Ttl, Attempts) ->
    timer:sleep(rand:uniform(10)),
    claim(Key, Node, Ttl, Attempts - 1).

owner(Class, Id) -> owner_key(own_key(Class, Id)).
owner(App, Class, Id) -> owner_key(own_key(App, Class, Id)).
owner_key(Key) ->
    case s_get(Key) of
        {ok, _Ver, Rec} ->
            case valid_owner(Rec) of
                true -> {ok, Rec};
                false -> {error, {corrupt_owner, Key}}
            end;
        not_found -> not_found;
        {error, _} = E -> E
    end.

release_cell(Class, Id, Node) ->
    Key = own_key(Class, Id),
    case s_get(Key) of
        {ok, Ver, Rec} ->
            case valid_owner(Rec) of
                false -> {error, {corrupt_owner, Key}};
                true ->
                    case maps:get(node, Rec) of
                        Node ->
                            case s_put_cas(
                                   Key, Rec#{expires_ms := 0}, Ver) of
                                {ok, _} -> ok;
                                {error, _} = E -> E
                            end;
                        Other -> {error, {owned_by, Other}}
                    end
            end;
        not_found -> ok;
        {error, _} = E -> E
    end.

force_expire_cell(Class, Id) ->
    Key = own_key(Class, Id),
    case s_get(Key) of
        {ok, Ver, Rec} ->
            case valid_owner(Rec) of
                true -> s_put_cas(Key, Rec#{expires_ms := 0}, Ver);
                false -> {error, {corrupt_owner, Key}}
            end;
        not_found -> {error, not_found};
        {error, _} = E -> E
    end.

%% --- Stale-owner fencing for cell state writes ---
%% State lives under an epoch-prefixed key, so even a writer that
%% races a takeover can only dirty its own epoch's partition;
%% readers follow the current owner epoch. The guard rejects any
%% epoch that is not exactly the current owner epoch (stale <
%% current, or a forged/future > current), and re-checks after
%% the write so a takeover mid-write is reported, not hidden.

state_key(Class, Id, Epoch) ->
    "cells/" ++ Class ++ "/" ++ Id ++ "/epoch-" ++
    integer_to_list(Epoch) ++ "/state".
prefix("default", Class, Id) -> "cells/" ++ Class ++ "/" ++ Id;
prefix(App, Class, Id) -> "apps/" ++ App ++ "/cells/" ++ Class ++ "/" ++ Id.
epoch_key(App, Class, Id, Epoch) ->
    prefix(App, Class, Id) ++ "/epoch-" ++ integer_to_list(Epoch) ++ "/state".
watermark_key(App, Class, Id) -> prefix(App, Class, Id) ++ "/acked".
owner_app("default", Class, Id) -> owner(Class, Id);
owner_app(App, Class, Id) -> owner(App, Class, Id).

%% Guarded write: epoch must be current, owner node must be this
%% node, ownership must be unexpired -- checked before AND after.
%% State is wrapped {nestd_acked, Epoch, Data} and an acked
%% watermark is recorded; reads may only fall back to the
%% watermark epoch (no stale resurrection). Watermark format:
%% {nestd_wm, Epoch, SnapshotSha, SnapshotCount, AckedCount,
%% LastDeltaSha} -- SnapshotCount/AckedCount bound the delta
%% records (epoch-<E>/delta/<count>) a reader may apply on top
%% of the snapshot; a delta past AckedCount was never acked
%% (stale/crashed writer) and is never applied. Legacy
%% watermarks {Epoch, Sha} parse as no deltas.
write_state_guarded(Class, Id, Epoch, Data) ->
    write_state_guarded_app("default", Class, Id, Epoch, Data).
write_state_guarded_app(App, Class, Id, Epoch, Data) ->
    case check_owner(App, Class, Id, Epoch) of
        ok ->
            Key = epoch_key(App, Class, Id, Epoch),
            case s_put(Key, {nestd_acked, Epoch, Data}) of
                {ok, _Ver} ->
                    Sha = crypto:hash(sha256, term_to_binary(Data)),
                    %% Cell-state snapshots move the delta
                    %% watermark; gate ack data (no count) must
                    %% not wipe the delta bounds of the cell
                    %% state it shares the epoch key with -- the
                    %% loader falls back to the mirror snapshot
                    %% plus acked deltas in that case. With no
                    %% watermark yet, record a legacy one so
                    %% takeover fallback still works.
                    WmResult =
                        case is_map(Data) andalso
                             is_integer(maps:get(count, Data,
                                                 none)) of
                            true ->
                                Count = data_count(Data),
                                s_put(watermark_key(App, Class, Id),
                                      {nestd_wm, Epoch, Sha, Count,
                                       Count, Sha});
                            false ->
                                case read_watermark_app(App, Class,
                                                        Id) of
                                    {ok, _} -> {ok, kept};
                                    not_found ->
                                        s_put(watermark_key(
                                                App, Class, Id),
                                              {Epoch, Sha});
                                    {error, _} = WmErr -> WmErr
                                end
                        end,
                    case WmResult of
                        {ok, _} ->
                            case check_owner(App, Class, Id, Epoch) of
                                ok -> {ok, Key};
                                {error, _} = E -> E
                            end;
                        {error, _} = E -> E
                    end;
                {error, _} = E -> E
            end;
        {error, _} = E -> E
    end.

data_count(Data) when is_map(Data) ->
    case maps:get(count, Data, 0) of
        C when is_integer(C), C >= 0 -> C;
        _ -> 0
    end;
data_count(_) -> 0.

delta_key(App, Class, Id, Epoch, Count) ->
    prefix(App, Class, Id) ++ "/epoch-" ++
    integer_to_list(Epoch) ++ "/delta/" ++
    lists:flatten(io_lib:format("~12..0B", [Count])).

%% Guarded delta write: same owner checks before AND after as a
%% snapshot write. The delta record lands in the writer's epoch
%% partition; only the watermark ack (written after the record)
%% makes it visible to readers, so a writer fenced mid-write
%% leaves an unacked orphan no reader applies.
write_delta_guarded_app(App, Class, Id, Epoch, Count, Record,
                        Wm) ->
    case check_owner(App, Class, Id, Epoch) of
        ok ->
            Key = delta_key(App, Class, Id, Epoch, Count),
            case s_put(Key, Record) of
                {ok, _Ver} ->
                    case s_put(watermark_key(App, Class, Id), Wm) of
                        {ok, _} ->
                            check_owner(App, Class, Id, Epoch);
                        {error, _} = E -> E
                    end;
                {error, _} = E -> E
            end;
        {error, _} = E -> E
    end.

read_delta_app(App, Class, Id, Epoch, Count) ->
    case s_get(delta_key(App, Class, Id, Epoch, Count)) of
        {ok, _Ver, Record} -> {ok, Record};
        Other -> Other
    end.

%% Best-effort delta cleanup after compaction/delete. Leftover
%% records at or below the snapshot count are ignored by
%% readers, so a failed delete is not a correctness error.
delete_deltas_app(_App, _Class, _Id, _Epoch, {From, To})
  when From > To ->
    ok;
delete_deltas_app(App, Class, Id, Epoch, {From, To}) ->
    _ = store_delete(delta_key(App, Class, Id, Epoch, From)),
    delete_deltas_app(App, Class, Id, Epoch, {From + 1, To}).

%% Delete every key a cell owns that is reachable without a
%% backend list operation (bucket mode has none): delta range
%% from the watermark, snapshot keys for watermark+current
%% epochs, watermark, mirror and ownership. The router's local
%% prefix sweep covers any older local orphans on top of this.
delete_cell_keys_app(App, Class, Id) ->
    Wm = read_watermark_app(App, Class, Id),
    Epochs = lists:usort(
               [E || {ok, #{epoch := E}} <- [Wm]] ++
               [E || {ok, #{epoch := E}} <-
                         [owner_app(App, Class, Id)]]),
    case Wm of
        {ok, #{epoch := WE, snap_count := Snap,
               acked_count := Acked}} ->
            %% Acked range plus the one possible unacked
            %% orphan a fenced writer may have left at Acked+1.
            delete_deltas_app(App, Class, Id, WE,
                              {Snap + 1, Acked + 1});
        _ -> ok
    end,
    Keys = [epoch_key(App, Class, Id, E) || E <- Epochs] ++
           [watermark_key(App, Class, Id),
            prefix(App, Class, Id) ++ "/state",
            prefix(App, Class, Id) ++ "/own"],
    [_ = store_delete(K) || K <- Keys],
    {ok, length(Keys)}.

%% Watermark as a map: #{epoch, snap_sha, snap_count,
%% acked_count, last_sha} | not_found | {error, _}.
read_watermark_app(App, Class, Id) ->
    case s_get(watermark_key(App, Class, Id)) of
        {ok, _Ver, Wm} -> parse_watermark(Wm);
        Other -> Other
    end.

parse_watermark({nestd_wm, Epoch, Sha, Snap, Acked, Last})
  when is_integer(Epoch), Epoch > 0, is_binary(Sha),
       is_integer(Snap), Snap >= 0,
       is_integer(Acked), Acked >= Snap, is_binary(Last) ->
    {ok, #{epoch => Epoch, snap_sha => Sha, snap_count => Snap,
           acked_count => Acked, last_sha => Last}};
parse_watermark({Epoch, Sha})
  when is_integer(Epoch), Epoch > 0, is_binary(Sha) ->
    %% Legacy pre-delta watermark: snapshot only, no deltas.
    {ok, #{epoch => Epoch, snap_sha => Sha, snap_count => legacy,
           acked_count => legacy, last_sha => Sha}};
parse_watermark(Other) ->
    {error, {corrupt_watermark, Other}}.

check_owner(App, Class, Id, Epoch) ->
    case owner_app(App, Class, Id) of
        not_found -> {error, no_owner};
        {error, _} = E -> E;
        {ok, #{epoch := Current}} when Epoch < Current ->
            {error, {stale_epoch, Epoch, Current}};
        {ok, #{epoch := Current}} when Epoch > Current ->
            {error, {unknown_epoch, Epoch, Current}};
        {ok, Rec = #{epoch := Epoch}} ->
            Node = node_id(),
            Exp = maps:get(expires_ms, Rec, 0),
            OwnerNode = maps:get(node, Rec, none),
            Expired = Exp =< now_ms(),
            if OwnerNode =/= Node ->
                   {error, {owned_by, OwnerNode, Epoch}};
               Expired ->
                   {error, {ownership_expired, Epoch}};
               true -> ok
            end
    end.

read_state_guarded(Class, Id) ->
    read_state_guarded_app("default", Class, Id).
read_state_guarded_app(App, Class, Id) ->
    case read_snapshot_app(App, Class, Id) of
        {ok, #{current_epoch := Current, data := Data}} ->
            {ok, Current, Data};
        Other -> Other
    end.

%% Snapshot + delta bounds for the cell loader:
%% {ok, #{current_epoch, snapshot_epoch, data, snap_count,
%% acked_count, snap_sha, last_sha}} | not_found | {error, _}.
%% snap_count/acked_count are `legacy` for pre-delta records
%% (reader treats them as the snapshot's own count, no deltas).
read_snapshot_app(App, Class, Id) ->
    case owner_app(App, Class, Id) of
        not_found -> {error, no_owner};
        {error, _} = E -> E;
        {ok, #{epoch := Epoch}} ->
            case s_get(epoch_key(App, Class, Id, Epoch)) of
                {ok, _V, {nestd_acked, Epoch, Data}} ->
                    snapshot_info(App, Class, Id, Epoch, Epoch,
                                  Data);
                {ok, _V, Legacy} ->
                    %% Pre-1.2.1 unwrapped current-epoch state.
                    snapshot_info(App, Class, Id, Epoch, Epoch,
                                  Legacy);
                not_found ->
                    read_watermark_snapshot(App, Class, Id, Epoch);
                {error, _} = E -> E
            end
    end.

snapshot_info(App, Class, Id, Current, SnapEpoch, Data) ->
    Base = #{current_epoch => Current,
             snapshot_epoch => SnapEpoch, data => Data},
    case read_watermark_app(App, Class, Id) of
        {ok, Wm = #{epoch := SnapEpoch}} ->
            {ok, Base#{snap_count => maps:get(snap_count, Wm),
                       acked_count => maps:get(acked_count, Wm),
                       snap_sha => maps:get(snap_sha, Wm),
                       last_sha => maps:get(last_sha, Wm)}};
        {ok, _OtherEpochWm} ->
            %% Snapshot newer than the watermark (crash between
            %% snapshot put and watermark put): the snapshot
            %% already covers every acked delta, none apply.
            {ok, Base#{snap_count => legacy,
                       acked_count => legacy,
                       snap_sha => crypto:hash(
                                     sha256, term_to_binary(Data)),
                       last_sha => crypto:hash(
                                     sha256, term_to_binary(Data))}};
        not_found ->
            {ok, Base#{snap_count => legacy,
                       acked_count => legacy,
                       snap_sha => crypto:hash(
                                     sha256, term_to_binary(Data)),
                       last_sha => crypto:hash(
                                     sha256, term_to_binary(Data))}};
        {error, _} = E -> E
    end.

%% Fallback ONLY to the acked watermark epoch, hash-verified.
%% No watermark / watermark is current-but-missing / hash
%% mismatch = not_found, never an older epoch resurrected.
read_watermark_snapshot(App, Class, Id, Current) ->
    case read_watermark_app(App, Class, Id) of
        {ok, Wm = #{epoch := WmEpoch, snap_sha := Sha}}
          when WmEpoch < Current ->
            case s_get(epoch_key(App, Class, Id, WmEpoch)) of
                {ok, _V2, {nestd_acked, WmEpoch, Data}} ->
                    case crypto:hash(sha256,
                                     term_to_binary(Data)) =:= Sha of
                        true ->
                            {ok, #{current_epoch => Current,
                                   snapshot_epoch => WmEpoch,
                                   data => Data,
                                   snap_count =>
                                       maps:get(snap_count, Wm),
                                   acked_count =>
                                       maps:get(acked_count, Wm),
                                   snap_sha => Sha,
                                   last_sha =>
                                       maps:get(last_sha, Wm)}};
                        false -> {error, acked_state_corrupt}
                    end;
                {ok, _V2, _Legacy} -> not_found;
                not_found -> not_found;
                {error, _} = E -> E
            end;
        {ok, _} -> not_found;
        not_found -> not_found;
        {error, _} = E -> E
    end.

%% --- Output-gate proof over the installed backend -----------------
%% gate_opts/4 builds nestd_gate proven options whose proof is a
%% backend re-read of the epoch state key (bucket GET in bucket
%% mode) requiring the exact Data, and whose ownership check is a
%% backend re-read of the owner record requiring Epoch. Feed to
%% nestd_gate:submit_proven/3 or release_after_proven/2.
gate_opts(Class, Id, Epoch, Data) ->
    #{epoch => Epoch,
      proof => fun() ->
                   case s_get(state_key(Class, Id, Epoch)) of
                       {ok, _Ver, {nestd_acked, Epoch, Data}} ->
                           {ok, {state_durable, backend_kind()}};
                       {ok, _Ver, Data} ->
                           {ok, {state_durable, backend_kind()}};
                       {ok, _Ver, {nestd_acked, _E, Other}} ->
                           {error, {state_mismatch, Other}};
                       {ok, _Ver, Other} ->
                           {error, {state_mismatch, Other}};
                       not_found -> {error, state_not_durable};
                       {error, _} = E -> E
                   end
               end,
      ownership => fun() ->
                       case check_owner("default", Class, Id, Epoch) of
                           ok -> {ok, Epoch};
                           {error, {stale_epoch, _, Current}} ->
                               {ok, Current};
                           {error, _} = E -> E
                       end
                   end}.

backend_kind() ->
    case backend() of local -> local; {bucket, _} -> bucket end.

%% write_state_proven(Class, Id, Epoch, Data, Reply)
%% Guarded write, then the reply is released only after the gate
%% proof + ownership re-read pass on the installed backend.
%% -> {ok, Reply} | {error, Reason} (reply never released on error)
write_state_proven(Class, Id, Epoch, Data, Reply) ->
    case write_state_guarded(Class, Id, Epoch, Data) of
        {ok, _Key} ->
            nestd_gate:release_after_proven(
              Reply, gate_opts(Class, Id, Epoch, Data));
        {error, _} = E -> E
    end.
