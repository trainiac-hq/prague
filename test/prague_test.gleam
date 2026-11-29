import broker.{type Inbox}
import gleam/erlang/process
import gleam/list
import gleam/string
import gleeunit
import prague.{type Consumer, Server}

pub fn main() -> Nil {
  broker.quiet()
  broker.prepare()
  gleeunit.main()
}

fn of_nowhere(inbox: Inbox) -> Consumer {
  prague.Consumer(
    name: inbox.name,
    servers: [Server("localhost", 1)],
    login: prague.Plain(fn() { #("somebody", "a secret") }),
    security: prague.Tls(prague.SystemCertificates),
    group: "a group",
    topics: ["a topic"],
    backlog_bytes: 8_000_000,
    on_message: fn(message) {
      process.send(inbox.messages, message)
      prague.Done
    },
    on_event: broker.hear(inbox, _),
  )
}

fn unreachable(retry_in_ms: Int) -> prague.Event {
  prague.Unreachable([#(Server("localhost", 1), "econnrefused")])
  |> prague.Disconnected(retry_in_ms:)
}

pub fn servers_that_cannot_be_reached_test() {
  let inbox = broker.inbox()
  let root = broker.start(inbox, of_nowhere(inbox))
  list.each([1000, 2000, 4000, 8000, 16_000, 32_000, 60_000, 60_000], fn(ms) {
    assert broker.next(inbox.connection, "Disconnected") == unreachable(ms)
    broker.ring(inbox, ms)
  })
  assert prague.stop(inbox.name) == prague.Left(unfinished: 0)
  broker.stop_tree(root)
  assert prague.stop(inbox.name) == prague.NotRunning
}

pub fn it_tries_again_by_itself_test() {
  let inbox = broker.inbox()
  let root = broker.start_as_usual(of_nowhere(inbox))
  assert broker.next(inbox.connection, "Disconnected") == unreachable(1000)
  assert broker.next(inbox.connection, "Disconnected") == unreachable(2000)
  broker.stop_tree(root)
}

pub fn a_timer_ends_with_its_process_test() {
  let inbox = broker.inbox()
  let root = broker.start(inbox, of_nowhere(inbox))
  assert broker.next(inbox.connection, "Disconnected") == unreachable(1000)
  let timer = broker.timer(inbox, 1000)
  broker.stop_tree(root)
  let name = broker.derived(inbox.name, "_connection")
  assert process.register(process.self(), name) == Ok(Nil)
  timer.ring()
  assert broker.rest(process.named_subject(name)) == []
}

pub fn a_printed_consumer_does_not_say_its_password_test() {
  let printed = string.inspect(of_nowhere(broker.inbox()))
  assert string.contains(printed, "a group")
  assert !string.contains(printed, "secret")
  assert !string.contains(printed, "somebody")
}

type Sent {
  Nothing
  Part
  Message
  TransactionEnd
}

@external(erlang, "prague_test_ffi", "fetched")
fn fetched(
  sends: List(Sent),
  again: Int,
) -> Result(#(Int, List(#(Int, BitArray))), String)

pub fn no_message_is_passed_over_test() {
  let five = Ok(#(6, [#(5, <<"five":utf8>>)]))
  assert fetched([Message], 2) == five
  assert fetched([Nothing, Message], 2) == five
  assert fetched([Nothing, Nothing, Message], 2) == five
  assert fetched([Part, Message], 2) == five
  assert fetched([Nothing, Nothing, Nothing], 2)
    == Error("nothing is sent from offset 5, and there's more")
  assert fetched([TransactionEnd], 2) == Ok(#(6, []))
}
