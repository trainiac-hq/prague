import broker.{type Inbox}
import gleam/erlang/process
import gleam/list
import gleam/string
import gleeunit
import prague.{type Consumer, Server}

pub fn main() -> Nil {
  broker.quiet()
  gleeunit.main()
}

fn of_nowhere(inbox: Inbox) -> Consumer {
  prague.consumer(
    name: inbox.name,
    servers: [Server("localhost", 1)],
    login: prague.Plain(username: "somebody", password: "a secret"),
    group: "a group",
    topics: ["a topic"],
    on_message: fn(message) {
      process.send(inbox.messages, message)
      prague.Done
    },
    on_event: process.send(inbox.events, _),
  )
  |> prague.reconnect(first_ms: 50, longest_ms: 200)
}

pub fn servers_that_cannot_be_reached_test() {
  let inbox = broker.inbox()
  let consumer = of_nowhere(inbox)
  let root = broker.start(consumer)
  let delays =
    list.map([50, 100, 200, 200], fn(expected) {
      let assert prague.Disconnected(problem, retry_in_ms:) =
        broker.next(inbox, "Disconnected")
      assert problem
        == prague.Unreachable([#(Server("localhost", 1), "econnrefused")])
      #(expected, retry_in_ms)
    })
  assert delays == [#(50, 50), #(100, 100), #(200, 200), #(200, 200)]
  assert process.is_alive(root)
  assert prague.stop(inbox.name) == prague.Left(unfinished: 0)
  assert broker.stop_tree(root) == "shutdown"
  assert prague.stop(inbox.name) == prague.NotRunning
}

pub fn a_printed_consumer_does_not_say_its_password_test() {
  let printed = string.inspect(of_nowhere(broker.inbox()))
  assert string.contains(printed, "a group")
  assert !string.contains(printed, "secret")
  assert !string.contains(printed, "somebody")
}

type Sent {
  Nothing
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
  assert fetched([Nothing, Nothing, Nothing], 2)
    == Error("nothing is sent from offset 5, and there's more")
  assert fetched([TransactionEnd], 2) == Ok(#(6, []))
}
