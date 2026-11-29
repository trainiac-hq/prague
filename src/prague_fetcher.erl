-module(prague_fetcher).
-export([start/6, fetch/2]).
-export([run/6, fetch_from/4]).

-include_lib("kafka_protocol/include/kpro.hrl").

-define(WAIT_MS, 5000).
-define(ANSWER_MS, 30000).
-define(TRIES, 40).
-define(TRY_AGAIN_MS, 500).

start(Connection, Topic, Partition, BytesAtOnce, After, Tell) ->
    proc_lib:spawn_link(?MODULE, run, [Connection, Topic, Partition, BytesAtOnce, After, Tell]).

fetch(Fetcher, From) ->
    Fetcher ! {fetch, From},
    nil.

run({Endpoints, Config}, Topic, Partition, BytesAtOnce, After, Tell) ->
    case kpro:connect_partition_leader(Endpoints, Config, Topic, Partition) of
        {ok, Connection} ->
            try
                serve({Connection, Topic, Partition, After}, BytesAtOnce, Tell)
            after
                kpro:close_connection(Connection)
            end;
        {error, Reason} ->
            Tell({failed, prague_ffi:leader_problem(Topic, Reason)})
    end.

serve(Place, BytesAtOnce, Tell) ->
    receive
        {fetch, From} ->
            try fetch_first(Place, From, BytesAtOnce) of
                {failed, Problem} ->
                    Tell({failed, Problem});
                Answer ->
                    Tell(Answer),
                    serve(Place, BytesAtOnce, Tell)
            catch
                error:Reason:Stack ->
                    Tell({failed, prague_ffi:unreadable(Reason, Stack)})
            end
    end.

fetch_first(Place, {some, Offset}, BytesAtOnce) ->
    fetch_from(Place, Offset, BytesAtOnce, ?TRIES);
fetch_first({Connection, Topic, Partition, _After} = Place, none, BytesAtOnce) ->
    case brod_utils:resolve_offset(Connection, Topic, Partition, earliest) of
        {ok, Offset} -> fetch_from(Place, Offset, BytesAtOnce, ?TRIES);
        {error, Reason} -> {failed, prague_ffi:leader_problem(Topic, Reason)}
    end.

fetch_from({Connection, Topic, Partition, _After} = Place, Offset, BytesAtOnce, Tries) ->
    Request = brod_kafka_request:fetch(
        Connection, Topic, Partition, Offset, ?WAIT_MS, 1, BytesAtOnce, ?kpro_read_committed
    ),
    case kpro:request_sync(Connection, Request, ?WAIT_MS + ?ANSWER_MS) of
        {ok, Response} ->
            case brod_utils:parse_rsp(Response) of
                {ok, #{batches := {incomplete_batch, Larger}}} ->
                    fetch_from(Place, Offset, Larger, Tries);
                {ok, #{header := undefined}} ->
                    try_again(Place, Offset, BytesAtOnce, Tries);
                {ok, #{header := Header, batches := Batches}} ->
                    case messages(Offset, Header, Batches) of
                        {Next, Messages} ->
                            {fetched, Next, [prague_ffi:message(Topic, Partition, M) || M <- Messages]};
                        none ->
                            case Offset < brod_utils:get_stable_offset(Header) of
                                true -> try_again(Place, Offset, BytesAtOnce, Tries);
                                false -> fetch_from(Place, Offset, BytesAtOnce, ?TRIES)
                            end
                    end;
                {error, offset_out_of_range} ->
                    gone;
                {error, Code} ->
                    {failed, prague_ffi:topic_problem(Topic, Code)}
            end;
        {error, {connection_down, Reason}} ->
            {failed, prague_ffi:lost(Reason)};
        {error, Reason} ->
            {failed, prague_ffi:lost(Reason)}
    end.

messages(Offset, Header, Batches) ->
    case brod_utils:flatten_batches(Offset, Header, Batches) of
        {Next, [_ | _] = Messages} ->
            {Next, Messages};
        {Next, []} when Next > Offset ->
            case lists:last(Batches) of
                {#{last_offset := Last}, _} when Last >= Offset -> {Next, []};
                _ -> none
            end;
        _ ->
            none
    end.

try_again(_Place, Offset, _BytesAtOnce, 0) ->
    {failed, {unreadable, <<"nothing is sent from offset ", (integer_to_binary(Offset))/binary, ", and there's more">>}};
try_again({_Connection, _Topic, _Partition, After} = Place, Offset, BytesAtOnce, Tries) ->
    Fetcher = self(),
    Again = make_ref(),
    After(?TRY_AGAIN_MS, fun() -> Fetcher ! Again, nil end),
    receive
        Again -> fetch_from(Place, Offset, BytesAtOnce, Tries - 1)
    end.
