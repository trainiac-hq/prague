import envoy
import exception
import gleam/bit_array
import gleam/bool
import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/otp/static_supervisor as supervisor
import gleam/string
import prague.{type Consumer, type Event, type Message}

pub type Broker {
  Broker(port: Int, tls_port: Int, authority: String, container: String)
}

pub fn with_broker(run: fn(Broker) -> Nil) -> Nil {
  case
    envoy.get("KAFKA_TEST_PORT"),
    envoy.get("KAFKA_TEST_TLS_PORT"),
    envoy.get("KAFKA_TEST_AUTHORITY"),
    envoy.get("KAFKA_TEST_CONTAINER")
  {
    Ok(port), Ok(tls_port), Ok(authority), Ok(container) -> {
      let assert Ok(port) = int.parse(port)
      let assert Ok(tls_port) = int.parse(tls_port)
      run(Broker(port:, tls_port:, authority:, container:))
    }
    port, tls_port, authority, container -> {
      let unset = [port, tls_port, authority, container]
      assert list.any(unset, fn(variable) { variable == Error(Nil) })
      Nil
    }
  }
}

pub type Kind {
  Topic
  Group
}

pub type Codec {
  Plain
  Gzip
  Zstd
}

@external(erlang, "prague_test_ffi", "create_topic")
fn do_create_topic(
  port: Int,
  topic: String,
  partitions: Int,
  settings: List(#(String, String)),
) -> Nil

@external(erlang, "prague_test_ffi", "allow")
fn do_allow(port: Int, user: String, kind: Kind, name: String) -> Nil

@external(erlang, "prague_test_ffi", "delete_records")
fn do_delete(port: Int, topic: String, partition: Int, before: Int) -> Nil

@external(erlang, "prague_test_ffi", "produce")
fn do_produce(
  port: Int,
  topic: String,
  partition: Int,
  messages: List(#(BitArray, List(#(String, BitArray)), BitArray)),
  codec: Codec,
) -> Int

@external(erlang, "prague_test_ffi", "committed")
fn do_committed(port: Int, group: String) -> List(#(String, Int, Int))

@external(erlang, "prague_test_ffi", "system_time_ms")
pub fn now_ms() -> Int

@external(erlang, "prague_test_ffi", "stop_tree")
pub fn stop_tree(pid: Pid) -> String

@external(erlang, "prague_test_ffi", "kill")
pub fn kill(pid: Pid) -> Nil

@external(erlang, "prague_test_ffi", "atoms")
pub fn atoms() -> Int

@external(erlang, "prague_test_ffi", "named")
fn do_named(name: process.Name(message), suffix: String) -> Result(Pid, Nil)

pub fn named(name: process.Name(message), suffix: String) -> Pid {
  named_by(name, suffix, now_ms() + 10_000)
}

fn named_by(name: process.Name(message), suffix: String, until: Int) -> Pid {
  case do_named(name, suffix), now_ms() < until {
    Ok(pid), True -> pid
    Ok(pid), False -> pid
    Error(Nil), True -> {
      process.sleep(20)
      named_by(name, suffix, until)
    }
    Error(Nil), False -> panic as { "nobody is called " <> suffix }
  }
}

@external(erlang, "prague_test_ffi", "coordinator_of")
pub fn coordinator_of(membership: Pid) -> Result(Pid, Nil)

@external(erlang, "prague_test_ffi", "readers_of")
pub fn readers_of(membership: Pid) -> List(Pid)

@external(erlang, "prague_test_ffi", "fetcher_of")
pub fn fetcher_of(reader: Pid) -> Result(Pid, Nil)

@external(erlang, "prague_test_ffi", "connections_below")
pub fn connections_below(membership: Pid) -> List(Pid)

pub fn paused(broker: Broker, run: fn() -> Nil) -> Nil {
  let said = shell("docker pause " <> broker.container)
  assert said == broker.container <> "\n"
  let ran = exception.rescue(run)
  let said = shell("docker unpause " <> broker.container)
  assert said == broker.container <> "\n"
  await_up(broker.port)
  assert ran == Ok(Nil)
}

@external(erlang, "prague_test_ffi", "await_up")
fn await_up(port: Int) -> Nil

@external(erlang, "prague_test_ffi", "with_zstd")
pub fn with_zstd(run: fn() -> Nil) -> Nil

pub fn restart(broker: Broker) -> String {
  let stopped = shell("docker stop -t 5 " <> broker.container)
  process.sleep(2000)
  let started = shell("docker start " <> broker.container)
  await_up(broker.port)
  [stopped, started]
  |> list.filter(fn(said) { said != broker.container <> "\n" })
  |> string.concat
}

@external(erlang, "prague_test_ffi", "shell")
pub fn shell(command: String) -> String

@external(erlang, "prague_test_ffi", "quiet")
pub fn quiet() -> Nil

pub fn unique(prefix: String) -> String {
  prefix <> "-" <> int.to_string(now_ms()) <> int.to_string(int.random(9999))
}

pub fn topic(broker: Broker, partitions: Int) -> String {
  let topic = unique("topic")
  do_create_topic(broker.port, topic, partitions, [])
  do_allow(broker.port, "reader", Topic, topic)
  topic
}

pub fn topic_for(broker: Broker, partitions: Int, bytes: String) -> String {
  let topic = unique("topic")
  do_create_topic(broker.port, topic, partitions, [
    #("max.message.bytes", bytes),
  ])
  do_allow(broker.port, "reader", Topic, topic)
  topic
}

pub fn create_topic(broker: Broker, topic: String, partitions: Int) -> Nil {
  do_create_topic(broker.port, topic, partitions, [])
}

pub fn allow(broker: Broker, user: String, kind: Kind, name: String) -> Nil {
  do_allow(broker.port, user, kind, name)
}

pub fn group(broker: Broker) -> String {
  let group = unique("group")
  do_allow(broker.port, "reader", Group, group)
  group
}

pub fn write(
  broker: Broker,
  topic: String,
  partition: Int,
  bodies: List(String),
) -> Int {
  let messages = list.map(bodies, fn(body) { #(<<>>, [], <<body:utf8>>) })
  do_produce(broker.port, topic, partition, messages, Plain)
}

pub fn write_with(
  broker: Broker,
  topic: String,
  partition: Int,
  messages: List(#(BitArray, List(#(String, BitArray)), BitArray)),
  codec: Codec,
) -> Int {
  do_produce(broker.port, topic, partition, messages, codec)
}

pub fn delete_before(
  broker: Broker,
  topic: String,
  partition: Int,
  offset: Int,
) -> Nil {
  do_delete(broker.port, topic, partition, offset)
}

pub fn places(
  broker: Broker,
  group: String,
  topic: String,
  wanted: List(#(Int, Int)),
) -> List(#(Int, Int)) {
  places_by(broker, group, topic, wanted, now_ms() + 10_000)
}

fn places_by(
  broker: Broker,
  group: String,
  topic: String,
  wanted: List(#(Int, Int)),
  until: Int,
) -> List(#(Int, Int)) {
  let found =
    do_committed(broker.port, group)
    |> list.filter_map(fn(each) {
      case each.0 == topic {
        True -> Ok(#(each.1, each.2))
        False -> Error(Nil)
      }
    })
  case found == wanted || now_ms() > until {
    True -> found
    False -> {
      process.sleep(200)
      places_by(broker, group, topic, wanted, until)
    }
  }
}

pub type Inbox {
  Inbox(
    name: process.Name(prague.Signal),
    messages: Subject(Message),
    events: Subject(Event),
  )
}

pub fn inbox() -> Inbox {
  Inbox(
    name: process.new_name("test_consumer"),
    messages: process.new_subject(),
    events: process.new_subject(),
  )
}

pub fn consumer(
  broker: Broker,
  inbox: Inbox,
  group: String,
  topics: List(String),
) -> Consumer {
  handling(broker, inbox, group, topics, fn(message) {
    process.send(inbox.messages, message)
    prague.Done
  })
}

pub fn handling(
  broker: Broker,
  inbox: Inbox,
  group: String,
  topics: List(String),
  on_message: fn(Message) -> prague.Next,
) -> Consumer {
  prague.consumer(
    name: inbox.name,
    servers: [prague.Server("localhost", broker.port)],
    login: prague.Plain(username: "reader", password: "reader"),
    group:,
    topics:,
    on_message:,
    on_event: process.send(inbox.events, _),
  )
  |> prague.security(prague.Unencrypted)
  |> prague.session_timeout(3000)
  |> prague.reconnect(first_ms: 100, longest_ms: 1000)
}

pub fn start(consumer: Consumer) -> Pid {
  let assert Ok(root) =
    supervisor.new(supervisor.OneForOne)
    |> supervisor.add(prague.supervised(consumer))
    |> supervisor.start
  root.pid
}

pub fn bodies(inbox: Inbox, count: Int) -> List(String) {
  list.map(messages(inbox, count), body)
}

pub fn body(message: Message) -> String {
  let assert Ok(text) = bit_array.to_string(message.body)
  text
}

pub fn messages(inbox: Inbox, count: Int) -> List(Message) {
  case count {
    0 -> []
    more ->
      case process.receive(inbox.messages, 20_000) {
        Ok(message) -> [message, ..messages(inbox, more - 1)]
        Error(Nil) -> []
      }
  }
}

pub fn bodies_now(inbox: Inbox) -> List(String) {
  list.map(messages_until_quiet(inbox, 500), body)
}

pub fn messages_until_quiet(inbox: Inbox, quiet_ms: Int) -> List(Message) {
  case process.receive(inbox.messages, quiet_ms) {
    Ok(message) -> [message, ..messages_until_quiet(inbox, quiet_ms)]
    Error(Nil) -> []
  }
}

pub fn messages_until(
  inbox: Inbox,
  enough: fn(List(Message)) -> Bool,
) -> List(Message) {
  gather(inbox, enough, now_ms() + 30_000, [])
}

fn gather(
  inbox: Inbox,
  enough: fn(List(Message)) -> Bool,
  until: Int,
  so_far: List(Message),
) -> List(Message) {
  use <- bool.guard(enough(so_far), list.reverse(so_far))
  case process.receive(inbox.messages, int.max(until - now_ms(), 0)) {
    Ok(message) -> gather(inbox, enough, until, [message, ..so_far])
    Error(Nil) -> list.reverse(so_far)
  }
}

pub fn until_done(
  inbox: Inbox,
  count: Int,
  done: fn(Message) -> Nil,
) -> List(Message) {
  case count {
    0 -> []
    more ->
      case process.receive(inbox.messages, 20_000) {
        Ok(message) -> {
          done(message)
          [message, ..until_done(inbox, more - 1, done)]
        }
        Error(Nil) -> []
      }
  }
}

pub type Counter

@external(erlang, "prague_test_ffi", "counter")
pub fn counter() -> Counter

@external(erlang, "prague_test_ffi", "counted")
pub fn count(counter: Counter) -> Int

pub fn nothing_more(inbox: Inbox, for_ms: Int) -> Bool {
  process.receive(inbox.messages, for_ms) == Error(Nil)
}

pub fn next(inbox: Inbox, kind: String) -> Event {
  next_by(inbox, kind, now_ms() + 20_000, [])
}

fn next_by(
  inbox: Inbox,
  kind: String,
  until: Int,
  passed: List(Event),
) -> Event {
  case process.receive(inbox.events, int.max(until - now_ms(), 0)) {
    Error(Nil) ->
      panic as {
        "no " <> kind <> ", only " <> string.inspect(list.reverse(passed))
      }
    Ok(event) ->
      case string.starts_with(string.inspect(event), kind) {
        True -> event
        False -> next_by(inbox, kind, until, [event, ..passed])
      }
  }
}

pub fn events(inbox: Inbox) -> List(Event) {
  case process.receive(inbox.events, 0) {
    Ok(event) -> [event, ..events(inbox)]
    Error(Nil) -> []
  }
}
