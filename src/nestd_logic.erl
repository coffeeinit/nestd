%% Pure decision core: no IO, no clocks, no randomness.
%% handle(State, Event) -> {State2, [Effect]}. Same core can drive a simulator.
-module(nestd_logic).
-export([new/0, handle/2]).

new() -> #{phase => inactive, epoch => 0, owner => none,
           pending => [], alarm => none, resident => 0, cap => 1000}.

handle(S = #{phase := inactive}, {activate, Node}) ->
    {S#{phase := restoring, owner := Node}, [{read_owner}, {recover_state}]};
handle(S = #{phase := restoring}, {cas_result, ok, Epoch}) ->
    {S#{phase := resident, epoch := Epoch}, [{publish_owner, Epoch}]};
handle(S = #{phase := restoring}, {cas_result, conflict}) ->
    {S#{phase := inactive, owner := none}, [{route_to_owner}]};
handle(S = #{phase := restoring}, restored) ->
    {S, [{claim_ownership}]};
handle(S = #{phase := resident, pending := P}, {message, Id}) ->
    {S#{pending := P ++ [Id]}, [{process, Id}]};
%% Output gate: reply released only after durability proof for that write.
handle(S = #{phase := resident, pending := P}, {write_proven, Id}) ->
    case lists:member(Id, P) of
        true -> {S#{pending := lists:delete(Id, P)}, [{release_output, Id}]};
        false -> {S, []}
    end;
handle(S, {alarm_set, At}) -> {S#{alarm := At}, [{persist_alarm_hint, At}]};
handle(S = #{alarm := At}, {tick, Now}) when At =/= none, Now >= At ->
    {S#{alarm := none}, [{fire_alarm}]};
handle(S = #{phase := resident, pending := []}, idle_timeout) ->
    {S#{phase := cleaning}, [{persist_state}, {stop_process}]};
handle(S = #{phase := resident}, idle_timeout) ->
    {S, []}; %% never hibernate with unproven outputs
handle(S = #{phase := cleaning}, cleaned) ->
    {S#{phase := inactive, owner := none}, []};
handle(S, fence) -> {S#{phase := fenced}, [{stop_process}, {reject_writes}]};
handle(S = #{resident := R, cap := Cap}, {pressure, _Ratio}) when R > Cap ->
    {S, [{shed_idle, R - Cap}]};
handle(S, {resident_count, N}) -> {S#{resident := N}, []};
handle(S, _Event) -> {S, []}.
