-module(prague_fetcher).
-export([start_link/4, fetch/2]).
-export([run/5]).
-export([from/4]).

-include_lib("kafka_protocol/include/kpro.hrl").

-define(WAIT_MS, 5000).
-define(ANSWER_MS, 30000).
-define(AGAIN, 40).
-define(AGAIN_MS, 500).

start_link({Endpoints, Config}, Topic, Partition, AtOnce) ->
    proc_lib:spawn_link(?MODULE, run, [self(), {Endpoints, Config}, Topic, Partition, AtOnce]).

fetch(Fetcher, From) ->
    Fetcher ! {kafka_fetch, From},
    nil.

run(Reader, {Endpoints, Config}, Topic, Partition, AtOnce) ->
    case kpro:connect_partition_leader(Endpoints, Config, Topic, Partition) of
        {ok, Connection} ->
            Where = {Connection, Topic, Partition},
            try asked(Reader, Where, AtOnce)
            after kpro:close_connection(Connection)
            end;
        {error, Reason} ->
            failed(Reader, prague_ffi:not_led(Topic, Reason))
    end.

asked(Reader, Where, AtOnce) ->
    receive
        {kafka_fetch, From} ->
            try fetched(Where, From, AtOnce) of
                {ok, Next, Messages} ->
                    Reader ! {kafka_fetched, self(), Next, Messages},
                    asked(Reader, Where, AtOnce);
                gone ->
                    Reader ! {kafka_gone, self()},
                    asked(Reader, Where, AtOnce);
                {failed, Problem} ->
                    failed(Reader, Problem)
            catch
                error:Reason:Stack ->
                    failed(Reader, prague_ffi:unreadable(Reason, Stack))
            end
    end.

failed(Reader, Problem) ->
    Reader ! {kafka_failed, self(), Problem},
    ok.

fetched(Where, {some, Offset}, AtOnce) ->
    from(Where, Offset, AtOnce, ?AGAIN);
fetched({Connection, Topic, Partition} = Where, none, AtOnce) ->
    case brod_utils:resolve_offset(Connection, Topic, Partition, earliest) of
        {ok, Offset} -> from(Where, Offset, AtOnce, ?AGAIN);
        {error, Reason} -> {failed, prague_ffi:not_led(Topic, Reason)}
    end.

from({Connection, Topic, Partition} = Where, Offset, AtOnce, Again) ->
    Request = brod_kafka_request:fetch(
        Connection, Topic, Partition, Offset, ?WAIT_MS, 1, AtOnce, ?kpro_read_committed
    ),
    case kpro:request_sync(Connection, Request, ?WAIT_MS + ?ANSWER_MS) of
        {ok, Response} ->
            case brod_utils:parse_rsp(Response) of
                {ok, #{batches := {incomplete_batch, Larger}}} ->
                    from(Where, Offset, Larger, Again);
                {ok, #{header := undefined}} ->
                    again(Where, Offset, AtOnce, Again);
                {ok, #{header := Header, batches := Batches}} ->
                    case next(Offset, Header, Batches) of
                        {ok, Next, Messages} ->
                            {ok, Next, [prague_ffi:message(Topic, Partition, M) || M <- Messages]};
                        nothing ->
                            case Offset < brod_utils:get_stable_offset(Header) of
                                true -> again(Where, Offset, AtOnce, Again);
                                false -> from(Where, Offset, AtOnce, ?AGAIN)
                            end
                    end;
                {error, offset_out_of_range} ->
                    gone;
                {error, Code} ->
                    {failed, prague_ffi:topic(Topic, Code)}
            end;
        {error, {connection_down, Reason}} ->
            {failed, prague_ffi:lost(Reason)};
        {error, Reason} ->
            {failed, prague_ffi:lost(Reason)}
    end.

next(Offset, Header, Batches) ->
    case brod_utils:flatten_batches(Offset, Header, Batches) of
        {Next, [First | Rest]} ->
            {ok, Next, [First | Rest]};
        {Next, []} when Next > Offset ->
            case lists:last(Batches) of
                {#{last_offset := Last}, Messages} when Last >= Offset, is_list(Messages) ->
                    {ok, Next, []};
                {Meta, Messages} when is_map(Meta) orelse Meta =:= undefined, is_list(Messages) ->
                    nothing
            end;
        {Next, []} when Next =< Offset ->
            nothing
    end.

again(Where, Offset, AtOnce, Again) when Again > 0 ->
    timer:sleep(?AGAIN_MS),
    from(Where, Offset, AtOnce, Again - 1);
again(Where, Offset, AtOnce, 0) when is_tuple(Where), is_integer(AtOnce) ->
    {failed, {unreadable, <<"nothing is sent from offset ", (integer_to_binary(Offset))/binary, ", and there's more">>}}.
