import broker.{type Broker, type Inbox}
import gleam/bool
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{None, Some}
import gleam/set
import gleam/string
import prague.{Partition, Server}

fn numbered(prefix: String, count: Int) -> List(String) {
  list.repeat(prefix, count)
  |> list.index_map(fn(prefix, index) { prefix <> int.to_string(index) })
}

pub fn reads_a_topic_once_and_in_order_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 3)
  let group = broker.group(broker)
  list.each([0, 1, 2], fn(partition) {
    assert broker.write(
        broker,
        topic,
        partition,
        numbered(int.to_string(partition) <> ":", 5),
      )
      == 0
  })
  let inbox = broker.inbox()
  let root =
    broker.start_as_usual(broker.consumer(broker, inbox, group, [topic]))
  assert broker.next(inbox, "Connected") == prague.Connected
  assert broker.next(inbox, "Assigned")
    == prague.Assigned([
      Partition(topic, 0, None),
      Partition(topic, 1, None),
      Partition(topic, 2, None),
    ])
  let read = broker.messages(inbox, 15)
  list.each([0, 1, 2], fn(partition) {
    assert list.filter(read, fn(message) { message.partition == partition })
      |> list.map(fn(message) { #(message.offset, broker.body(message)) })
      == list.index_map(
        numbered(int.to_string(partition) <> ":", 5),
        fn(body, offset) { #(offset, body) },
      )
  })
  assert broker.places(broker, group, topic, [#(0, 5), #(1, 5), #(2, 5)])
    == [#(0, 5), #(1, 5), #(2, 5)]
  assert broker.write(broker, topic, 1, ["later"]) == 5
  assert broker.bodies(inbox, 1) == ["later"]
  assert broker.nothing_more(inbox, 300)
  assert broker.stop_tree(root) == "shutdown"
}

pub fn a_message_is_as_it_was_written_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let bytes = <<0, 1, 2, 255>>
  let before = broker.now_ms()
  let codecs = [broker.Plain, broker.Gzip]
  assert list.map(codecs, fn(codec) {
      let name = string.inspect(codec)
      broker.write_with(
        broker,
        topic,
        0,
        [
          #(<<name:utf8>>, [#("one", bytes), #("one", <<>>)], bytes),
          #(<<>>, [], <<string.repeat(name, 1000):utf8>>),
        ],
        codec,
      )
    })
    == [0, 2]
  let inbox = broker.inbox()
  let root =
    broker.start(broker.consumer(broker, inbox, broker.group(broker), [topic]))
  let read = broker.messages(inbox, 4)
  assert list.map(read, fn(message) {
      #(message.offset, message.key, message.headers, message.body)
    })
    == list.index_map(codecs, fn(codec, index) {
      let name = string.inspect(codec)
      [
        #(index * 2, <<name:utf8>>, [#("one", bytes), #("one", <<>>)], bytes),
        #(index * 2 + 1, <<>>, [], <<string.repeat(name, 1000):utf8>>),
      ]
    })
    |> list.flatten
  list.each(read, fn(message) {
    let assert Some(at_ms) = message.at_ms
    assert at_ms >= before - 1000
    assert at_ms <= broker.now_ms() + 1000
  })
  assert broker.stop_tree(root) == "shutdown"
}

pub fn a_large_message_test() {
  use broker <- broker.with_broker
  let topic = broker.topic_for(broker, 1, "5000000")
  let group = broker.group(broker)
  let large = string.repeat("large", 500_000)
  assert broker.write(broker, topic, 0, ["a"]) == 0
  assert broker.write(broker, topic, 0, [large]) == 1
  assert broker.write(broker, topic, 0, ["b"]) == 2
  let inbox = broker.inbox()
  let root = broker.start(broker.consumer(broker, inbox, group, [topic]))
  assert broker.bodies(inbox, 3) == ["a", large, "b"]
  assert broker.places(broker, group, topic, [#(0, 3)]) == [#(0, 3)]
  assert broker.stop_tree(root) == "shutdown"
}

pub fn goes_on_from_the_groups_place_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, numbered("a", 4)) == 0
  let first = broker.inbox()
  let consumer = broker.consumer(broker, first, group, [topic])
  let root = broker.start(consumer)
  assert broker.bodies(first, 4) == numbered("a", 4)
  assert prague.stop(first.name) == prague.Left(unfinished: 0)
  assert broker.stop_tree(root) == "shutdown"
  assert broker.places(broker, group, topic, [#(0, 4)]) == [#(0, 4)]

  assert broker.write(broker, topic, 0, numbered("b", 2)) == 4
  let second = broker.inbox()
  let root = broker.start(broker.consumer(broker, second, group, [topic]))
  assert broker.next(second, "Assigned")
    == prague.Assigned([Partition(topic, 0, Some(4))])
  assert broker.bodies(second, 2) == numbered("b", 2)
  assert broker.nothing_more(second, 300)
  assert broker.stop_tree(root) == "shutdown"
}

fn patient(
  broker: Broker,
  inbox: Inbox,
  group: String,
  topic: String,
) -> prague.Consumer {
  broker.handling(broker, inbox, group, [topic], fn(message) {
    use done <- prague.Later
    process.send(inbox.messages, message)
    process.send(inbox.dones, done)
  })
}

pub fn the_place_moves_only_past_what_is_done_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, numbered("a", 4)) == 0
  let inbox = broker.inbox()
  let consumer = patient(broker, inbox, group, topic)
  let root = broker.start(consumer)
  let assert [zero, one, two, three] = broker.dones(inbox, 4)
  two()
  one()
  process.sleep(2500)
  assert broker.places(broker, group, topic, []) == []
  zero()
  assert broker.places(broker, group, topic, [#(0, 3)]) == [#(0, 3)]
  zero()
  three()
  assert broker.places(broker, group, topic, [#(0, 4)]) == [#(0, 4)]
  assert broker.stop_tree(root) == "shutdown"
}

pub fn what_is_not_done_comes_again_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, numbered("a", 4)) == 0
  let first = broker.inbox()
  let consumer = patient(broker, first, group, topic)
  let root = broker.start(consumer)
  let assert [zero, one, two, three] = broker.dones(first, 4)
  zero()
  two()
  assert prague.stop(first.name) == prague.Left(unfinished: 2)
  assert broker.next(first, "Released") == prague.Released(unfinished: 2)
  one()
  three()
  assert broker.stop_tree(root) == "shutdown"
  three()
  assert broker.places(broker, group, topic, [#(0, 1)]) == [#(0, 1)]

  let second = broker.inbox()
  let root = broker.start(broker.consumer(broker, second, group, [topic]))
  assert broker.bodies(second, 3) == ["a1", "a2", "a3"]
  assert broker.stop_tree(root) == "shutdown"
}

pub fn stopping_waits_for_what_is_in_hand_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 2)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, numbered("a", 3)) == 0
  assert broker.write(broker, topic, 1, numbered("b", 3)) == 0
  let inbox = broker.inbox()
  let consumer = patient(broker, inbox, group, topic)
  let root = broker.start(consumer)
  assert list.length(broker.messages(inbox, 6)) == 6
  let dones = broker.dones(inbox, 6)
  process.spawn(fn() {
    process.sleep(700)
    list.each(dones, fn(done) { done() })
  })
  assert prague.stop(inbox.name) == prague.Left(unfinished: 0)
  assert broker.places(broker, group, topic, [#(0, 3), #(1, 3)])
    == [#(0, 3), #(1, 3)]
  assert broker.write(broker, topic, 0, ["more"]) == 3
  assert broker.nothing_more(inbox, 1500)
  assert prague.stop(inbox.name) == prague.Left(unfinished: 0)
  assert broker.stop_tree(root) == "shutdown"
}

pub fn messages_in_a_handler_that_hangs_come_again_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, numbered("a", 4)) == 0
  let inbox = broker.inbox()
  let consumer =
    broker.handling(broker, inbox, group, [topic], fn(message) {
      use done <- prague.Later
      process.send(inbox.messages, message)
      process.send(inbox.dones, done)
      case message.offset == 3 {
        True -> process.sleep_forever()
        False -> Nil
      }
    })
  let root = broker.start(consumer)
  assert list.length(broker.messages(inbox, 4)) == 4
  assert prague.stop(inbox.name) == prague.Left(unfinished: 4)
  assert broker.next(inbox, "Released") == prague.Released(unfinished: 4)
  assert broker.stop_tree(root) == "shutdown"
}

pub fn losing_the_group_is_news_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, numbered("a", 4)) == 0
  let inbox = broker.inbox()
  let root = broker.start(patient(broker, inbox, group, topic))
  assert list.length(broker.messages(inbox, 4)) == 4
  kill_coordinator(inbox.name)
  assert broker.next(inbox, "Released") == prague.Released(unfinished: 4)
  assert broker.next(inbox, "Disconnected")
    == prague.Disconnected(prague.Lost("killed"), retry_in_ms: 100)
  let again = broker.messages(inbox, 4)
  assert list.map(again, broker.body) == numbered("a", 4)
  assert broker.finish(inbox, 8) == 8
  assert broker.stop_tree(root) == "shutdown"
}

pub fn a_supervisor_that_stops_leaves_the_group_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, numbered("a", 3)) == 0
  let inbox = broker.inbox()
  let consumer = patient(broker, inbox, group, topic)
  let root = broker.start(consumer)
  let dones = broker.dones(inbox, 3)
  assert broker.members(broker, group) == 1
  process.spawn(fn() {
    process.sleep(500)
    list.each(dones, fn(done) { done() })
  })
  assert broker.stop_tree(root) == "shutdown"
  assert broker.members(broker, group) == 0
  assert broker.next(inbox, "Released") == prague.Released(unfinished: 0)
  assert broker.places(broker, group, topic, [#(0, 3)]) == [#(0, 3)]
  let next = broker.inbox()
  let root = broker.start(broker.consumer(broker, next, group, [topic]))
  assert broker.next(next, "Assigned")
    == prague.Assigned([Partition(topic, 0, Some(3))])
  assert broker.stop_tree(root) == "shutdown"
}

pub fn a_handler_that_crashes_is_handed_the_message_again_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, numbered("a", 3)) == 0
  let inbox = broker.inbox()
  let tries = broker.counter()
  let consumer =
    broker.handling(broker, inbox, group, [topic], fn(message) {
      process.send(inbox.messages, message)
      case message.offset == 1 && broker.count(tries) <= 2 {
        True -> panic as "on purpose"
        False -> prague.Done
      }
    })
  let root = broker.start(consumer)
  let delays =
    list.map([100, 200], fn(expected) {
      let assert prague.Interrupted(
        topic: interrupted,
        partition: 0,
        problem: prague.HandlerCrashed(exception),
        retry_in_ms:,
      ) = broker.next(inbox, "Interrupted")
      assert interrupted == topic
      assert string.contains(string.inspect(exception), "on purpose")
      #(expected, retry_in_ms)
    })
  assert delays == [#(100, 100), #(200, 200)]
  assert broker.bodies(inbox, 5) == ["a0", "a1", "a1", "a1", "a2"]
  assert broker.places(broker, group, topic, [#(0, 3)]) == [#(0, 3)]
  assert broker.events(inbox) == []
  assert broker.stop_tree(root) == "shutdown"
}

pub fn a_handler_that_crashes_once_it_is_done_is_handed_the_message_again_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, numbered("a", 3)) == 0
  let inbox = broker.inbox()
  let tries = broker.counter()
  let consumer =
    broker.handling(broker, inbox, group, [topic], fn(message) {
      use done <- prague.Later
      process.send(inbox.messages, message)
      done()
      case message.offset == 1 && broker.count(tries) == 1 {
        True -> panic as "on purpose"
        False -> Nil
      }
    })
  let root = broker.start(consumer)
  assert broker.bodies(inbox, 4) == ["a0", "a1", "a1", "a2"]
  assert broker.places(broker, group, topic, [#(0, 3)]) == [#(0, 3)]
  assert broker.stop_tree(root) == "shutdown"
}

pub fn reading_waits_for_the_handler_test() {
  use broker <- broker.with_broker
  let large = string.repeat("x", 300_000)
  reading_waits(broker, fn(topic) { broker.write(broker, topic, 0, [large]) })
  reading_waits(broker, fn(topic) {
    let message = #(<<>>, [#("large", <<large:utf8>>)], <<>>)
    broker.write_with(broker, topic, 0, [message], broker.Plain)
  })
}

fn reading_waits(broker: Broker, write: fn(String) -> Int) -> Nil {
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  let offsets = list.map(list.repeat(topic, 14), write)
  assert list.last(offsets) == Ok(13)
  let inbox = broker.inbox()
  let consumer =
    prague.Consumer(
      ..patient(broker, inbox, group, topic),
      backlog_bytes: 500_000,
    )
  let root = broker.start(consumer)
  assert list.length(broker.messages(inbox, 2)) == 2
  assert broker.nothing_more(inbox, 1500)
  let assert [one, two] = broker.dones(inbox, 2)
  assert broker.size(one) < 1000
  one()
  two()
  assert broker.finish(inbox, 12) == 12
  assert broker.places(broker, group, topic, [#(0, 14)]) == [#(0, 14)]
  assert broker.stop_tree(root) == "shutdown"
}

fn refused_with(inbox: Inbox, consumer: prague.Consumer) -> prague.Problem {
  let root = broker.start(consumer)
  let assert prague.Disconnected(problem, retry_in_ms: 100) =
    broker.next(inbox, "Disconnected")
  let assert prague.Disconnected(again, retry_in_ms: 200) =
    broker.next(inbox, "Disconnected")
  assert again == problem
  assert process.is_alive(root)
  assert broker.stop_tree(root) == "shutdown"
  problem
}

pub fn a_wrong_password_is_news_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  let inbox = broker.inbox()
  let consumer =
    broker.logged_in(broker, inbox, "reader", "wrong", group, topic)
  assert refused_with(inbox, consumer)
    == prague.LoginRefused(
      "Authentication failed: Invalid username or password",
    )
}

pub fn what_the_login_may_not_do_is_news_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let inbox = broker.inbox()
  let group = broker.unique("group")
  let consumer =
    broker.logged_in(broker, inbox, "reader", "reader", group, topic)
  assert refused_with(inbox, consumer) == prague.GroupForbidden(group)
  let consumer =
    broker.logged_in(broker, inbox, "stranger", "stranger", group, topic)
  assert refused_with(inbox, consumer) == prague.TopicForbidden(topic)
}

pub fn a_topic_that_is_not_there_yet_test() {
  use broker <- broker.with_broker
  let topic = broker.unique("topic")
  let group = broker.group(broker)
  let inbox = broker.inbox()
  let root =
    broker.start(broker.logged_in(broker, inbox, "admin", "admin", group, topic))
  let assert prague.Disconnected(problem, retry_in_ms: 100) =
    broker.next(inbox, "Disconnected")
  assert problem == prague.NoSuchTopic(topic)
  broker.create_topic(broker, topic, 1)
  assert broker.write(broker, topic, 0, ["there"]) == 0
  assert broker.next(inbox, "Connected") == prague.Connected
  assert broker.bodies(inbox, 1) == ["there"]
  assert broker.stop_tree(root) == "shutdown"
}

pub fn certificates_are_checked_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 2)
  let group = broker.group(broker)
  let authority = prague.CertificateFile(broker.authority)
  let inbox = broker.inbox()
  let unreachable = fn(host, why) {
    prague.Unreachable([#(Server(host, broker.tls_port), why)])
  }
  assert refused_with(
      inbox,
      broker.over_tls(
        broker,
        inbox,
        group,
        topic,
        "localhost",
        prague.SystemCertificates,
      ),
    )
    == unreachable("localhost", "TLS unknown_ca")
  assert refused_with(
      inbox,
      broker.over_tls(broker, inbox, group, topic, "127.0.0.1", authority),
    )
    == unreachable("127.0.0.1", "TLS bad_certificate")
  let assert prague.Unreachable([#(Server("localhost", port), why)]) =
    refused_with(
      inbox,
      broker.over_tls(
        broker,
        inbox,
        group,
        topic,
        "localhost",
        prague.CertificateFile("/nowhere.pem"),
      ),
    )
  assert port == broker.tls_port
  assert string.contains(why, "nowhere.pem")

  assert broker.write(broker, topic, 0, ["a"]) == 0
  assert broker.write(broker, topic, 1, ["b"]) == 0
  let root =
    broker.start(broker.over_tls(
      broker,
      inbox,
      group,
      topic,
      "localhost",
      authority,
    ))
  assert list.sort(broker.bodies(inbox, 2), string.compare) == ["a", "b"]
  assert broker.places(broker, group, topic, [#(0, 1), #(1, 1)])
    == [#(0, 1), #(1, 1)]
  assert broker.stop_tree(root) == "shutdown"
}

pub fn messages_that_are_not_kept_are_skipped_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, numbered("a", 6)) == 0
  let first = broker.inbox()
  let consumer = patient(broker, first, group, topic)
  let root = broker.start(consumer)
  let assert [zero, ..rest] = broker.dones(first, 6)
  assert list.length(rest) == 5
  zero()
  assert broker.places(broker, group, topic, [#(0, 1)]) == [#(0, 1)]
  assert prague.stop(first.name) == prague.Left(unfinished: 5)
  assert broker.stop_tree(root) == "shutdown"
  broker.delete_before(broker, topic, 0, 4)

  let second = broker.inbox()
  let root = broker.start(broker.consumer(broker, second, group, [topic]))
  assert broker.next(second, "Skipped")
    == prague.Skipped(topic:, partition: 0, place: Some(1))
  assert broker.bodies(second, 2) == ["a4", "a5"]
  assert broker.places(broker, group, topic, [#(0, 6)]) == [#(0, 6)]
  assert broker.stop_tree(root) == "shutdown"
}

pub fn stopping_does_not_wait_for_a_silent_broker_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, ["a"]) == 0
  let inbox = broker.inbox()
  let consumer = broker.consumer(broker, inbox, group, [topic])
  let root = broker.start(consumer)
  assert broker.bodies(inbox, 1) == ["a"]
  broker.paused(broker, fn() {
    let before = broker.now_ms()
    assert prague.stop(inbox.name) == prague.Abandoned(unfinished: 0)
    assert broker.now_ms() - before < 7000
  })
  assert broker.stop_tree(root) == "shutdown"
}

pub fn a_supervisor_does_not_wait_for_a_silent_broker_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, ["a"]) == 0
  let inbox = broker.inbox()
  let root = broker.start(broker.consumer(broker, inbox, group, [topic]))
  assert broker.bodies(inbox, 1) == ["a"]
  broker.paused(broker, fn() {
    let before = broker.now_ms()
    assert broker.stop_tree(root) == "shutdown"
    assert broker.now_ms() - before < 7000
  })
}

pub fn a_group_shares_its_partitions_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 4)
  let group = broker.group(broker)
  let one = broker.inbox()
  let first = broker.consumer(broker, one, group, [topic])
  let first_root = broker.start(first)
  let assert prague.Assigned(all) = broker.next(one, "Assigned")
  assert list.length(all) == 4
  list.each([0, 1, 2, 3], fn(partition) {
    assert broker.write(broker, topic, partition, numbered("a", 3)) == 0
  })
  assert list.length(broker.bodies(one, 12)) == 12

  let two = broker.inbox()
  let second = broker.consumer(broker, two, group, [topic])
  let second_root = broker.start(second)
  assert broker.next(one, "Released") == prague.Released(unfinished: 0)
  let assert prague.Assigned(some) = broker.next(one, "Assigned")
  let assert prague.Assigned(others) = broker.next(two, "Assigned")
  assert list.length(some) == 2
  assert list.length(others) == 2
  assert list.append(some, others)
    |> list.map(fn(partition) { #(partition.number, partition.from) })
    |> list.sort(fn(a, b) { int.compare(a.0, b.0) })
    == [#(0, Some(3)), #(1, Some(3)), #(2, Some(3)), #(3, Some(3))]
  list.each([0, 1, 2, 3], fn(partition) {
    assert broker.write(broker, topic, partition, numbered("b", 3)) == 3
  })
  assert list.length(broker.bodies(one, 6)) == 6
  assert list.length(broker.bodies(two, 6)) == 6

  assert prague.stop(one.name) == prague.Left(unfinished: 0)
  let assert prague.Assigned(all) = broker.next(two, "Assigned")
  assert list.length(all) == 4
  list.each([0, 1, 2, 3], fn(partition) {
    assert broker.write(broker, topic, partition, numbered("c", 3)) == 6
  })
  assert list.length(broker.bodies(two, 12)) == 12
  assert broker.nothing_more(one, 100)
  assert broker.nothing_more(two, 500)
  assert broker.stop_tree(first_root) == "shutdown"
  assert broker.stop_tree(second_root) == "shutdown"
}

fn reads_no_more(name: process.Name(prague.Signal), tries: Int) -> Bool {
  let closed = list.is_empty(broker.readers_of(broker.named(name, "")))
  use <- bool.guard(closed || tries == 0, closed)
  process.sleep(20)
  reads_no_more(name, tries - 1)
}

pub fn sharing_out_again_waits_for_what_is_in_hand_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 2)
  let group = broker.group(broker)
  list.each([0, 1], fn(partition) {
    assert broker.write(broker, topic, partition, numbered("a", 3)) == 0
  })
  let one = broker.inbox()
  let first = patient(broker, one, group, topic)
  let first_root = broker.start(first)
  assert list.length(broker.messages(one, 6)) == 6
  let two = broker.inbox()
  let second_root = broker.start(broker.consumer(broker, two, group, [topic]))
  assert reads_no_more(one.name, 500)
  assert broker.finish(one, 6) == 6
  assert broker.next(one, "Released") == prague.Released(unfinished: 0)
  let assert prague.Assigned([partition]) = broker.next(two, "Assigned")
  assert partition.from == Some(3)
  assert broker.nothing_more(two, 500)
  assert broker.stop_tree(first_root) == "shutdown"
  assert broker.stop_tree(second_root) == "shutdown"
}

fn place(message: prague.Message) -> #(Int, Int) {
  #(message.partition, message.offset)
}

fn places(messages: List(prague.Message)) -> set.Set(#(Int, Int)) {
  list.map(messages, place) |> set.from_list
}

fn came_again(
  rounds: List(List(prague.Message)),
  before: set.Set(#(Int, Int)),
) -> Int {
  case rounds {
    [] -> 0
    [round, ..later] ->
      list.count(round, fn(message) { set.contains(before, place(message)) })
      + came_again(later, set.union(before, places(round)))
  }
}

type When {
  Committed
  AtOnce
}

fn surviving(
  broker: Broker,
  when: When,
  harm: fn(process.Name(prague.Signal)) -> Nil,
) -> Int {
  let topic = broker.topic(broker, 2)
  let group = broker.group(broker)
  let inbox = broker.inbox()
  let name = inbox.name
  let consumer = broker.consumer(broker, inbox, group, [topic])
  let root = broker.start(consumer)
  let committed = fn(each) {
    assert broker.places(broker, group, topic, [#(0, each), #(1, each)])
      == [#(0, each), #(1, each)]
  }
  let round = fn(so_far, prefix, total) {
    list.each([0, 1], fn(partition) {
      assert broker.write(broker, topic, partition, numbered(prefix, 5)) >= 0
    })
    let more =
      broker.messages_until(inbox, fn(more) {
        set.size(places(list.append(so_far, more))) == total
      })
    assert set.size(places(list.append(so_far, more))) == total
    case when {
      Committed -> {
        committed(total / 2)
        list.append(more, broker.messages_until_quiet(inbox, 0))
      }
      AtOnce -> more
    }
  }
  let first = round([], "a", 10)
  harm(name)
  let second = round(first, "b", 20)
  let atoms = broker.atoms()
  harm(name)
  let third = round(list.append(first, second), "c", 30)
  committed(15)
  let rounds = [first, second, third, broker.messages_until_quiet(inbox, 300)]
  let all = list.flatten(rounds)
  assert set.size(places(all)) == 30
  assert process.is_alive(root)
  assert broker.atoms() == atoms
  assert broker.stop_tree(root) == "shutdown"
  case when {
    Committed -> came_again(rounds, set.new())
    AtOnce -> list.length(all) - set.size(places(all))
  }
}

fn kill_client(name: process.Name(prague.Signal)) -> Nil {
  broker.kill(broker.named(name, "_client"))
}

fn kill_connection(name: process.Name(prague.Signal)) -> Nil {
  broker.kill(broker.named(name, "_connection"))
}

fn kill_membership(name: process.Name(prague.Signal)) -> Nil {
  broker.kill(broker.named(name, ""))
}

fn kill_coordinator(name: process.Name(prague.Signal)) -> Nil {
  let assert Ok(pid) = broker.coordinator_of(broker.named(name, ""))
  broker.kill(pid)
}

fn kill_reader(name: process.Name(prague.Signal)) -> Nil {
  let assert Ok(pid) = list.first(broker.readers_of(broker.named(name, "")))
  broker.kill(pid)
}

fn kill_fetcher(name: process.Name(prague.Signal)) -> Nil {
  let assert Ok(reader) = list.first(broker.readers_of(broker.named(name, "")))
  let assert Ok(pid) = broker.fetcher_of(reader)
  broker.kill(pid)
}

fn kill_connections(name: process.Name(prague.Signal)) -> Nil {
  let connections = broker.connections_below(broker.named(name, ""))
  assert list.length(connections) == 3
  list.each(connections, broker.kill)
}

pub fn killing_the_client_test() {
  use broker <- broker.with_broker
  assert surviving(broker, Committed, kill_client) == 0
}

pub fn killing_the_connection_test() {
  use broker <- broker.with_broker
  assert surviving(broker, Committed, kill_connection) == 0
}

pub fn killing_the_membership_test() {
  use broker <- broker.with_broker
  assert surviving(broker, Committed, kill_membership) == 0
}

pub fn killing_the_coordinator_test() {
  use broker <- broker.with_broker
  assert surviving(broker, Committed, kill_coordinator) == 0
}

pub fn killing_a_reader_test() {
  use broker <- broker.with_broker
  assert surviving(broker, Committed, kill_reader) == 0
}

pub fn killing_a_fetcher_test() {
  use broker <- broker.with_broker
  assert surviving(broker, Committed, kill_fetcher) == 0
}

pub fn killing_every_connection_test() {
  use broker <- broker.with_broker
  assert surviving(broker, Committed, kill_connections) == 0
}

pub fn killing_the_client_at_once_test() {
  use broker <- broker.with_broker
  assert surviving(broker, AtOnce, kill_client) == 0
}

pub fn killing_the_connection_at_once_test() {
  use broker <- broker.with_broker
  assert surviving(broker, AtOnce, kill_connection) == 0
}

pub fn killing_the_membership_at_once_test() {
  use broker <- broker.with_broker
  assert surviving(broker, AtOnce, kill_membership) <= 30
}

pub fn killing_the_coordinator_at_once_test() {
  use broker <- broker.with_broker
  assert surviving(broker, AtOnce, kill_coordinator) <= 30
}

pub fn killing_a_fetcher_at_once_test() {
  use broker <- broker.with_broker
  assert surviving(broker, AtOnce, kill_fetcher) == 0
}

pub fn restarting_the_broker_test() {
  use broker <- broker.with_broker
  let restart = fn(name) {
    let membership = broker.named(name, "")
    assert broker.restart(broker) == ""
    assert process.is_alive(membership)
  }
  assert surviving(broker, Committed, restart) == 0
}

pub fn what_cannot_be_read_is_news_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group(broker)
  assert broker.write(broker, topic, 0, ["a"]) == 0
  assert broker.write_with(
      broker,
      topic,
      0,
      [#(<<>>, [], <<"b":utf8>>)],
      broker.Zstd,
    )
    == 1
  let inbox = broker.inbox()
  let root = broker.start(broker.consumer(broker, inbox, group, [topic]))
  let assert prague.Interrupted(
    topic: interrupted,
    partition: 0,
    problem: prague.Unreadable(why),
    retry_in_ms: 100,
  ) = broker.next(inbox, "Interrupted")
  assert interrupted == topic
  assert why == "undef in ezstd"
  assert process.is_alive(root)
  use <- broker.with_zstd
  assert list.contains(
    broker.bodies(inbox, 2) |> list.append(broker.bodies_now(inbox)),
    "b",
  )
  assert broker.stop_tree(root) == "shutdown"
}
