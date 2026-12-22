%% Structured append log per cell + tail. Stored as lines in store dir.
-module(nestd_log).
-export([append/3, tail/3]).
append(Class,Id,Msg) ->
    P = path(Class,Id), ok=filelib:ensure_dir(P),
    Line = io_lib:format("~p ~s~n",[erlang:system_time(second),Msg]),
    file:write_file(P,Line,[append]).
tail(Class,Id,N) ->
    case file:read_file(path(Class,Id)) of
        {ok,Bin} -> Lines=[L||L<-binary:split(Bin,<<"\n">>,[global]),L=/=<<>>],
                    lists:nthtail(max(0,length(Lines)-N),Lines);
        {error,enoent} -> [] end.
path(C,I) -> filename:join([nestd_store:dir(),"logs",C,I++".log"]).
