import broker.{type Broker, type Inbox}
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
  let group = broker.group()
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
  assert broker.next(inbox.connection, "Connected") == prague.Connected
  assert broker.next(inbox.group, "Assigned")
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
  assert broker.write(broker, topic, 1, ["later"]) == 5
  assert broker.bodies(inbox, 1) == ["later"]
  broker.placed(broker, group, topic, [#(0, 5), #(1, 6), #(2, 5)])
  broker.stop_tree(root)
  assert broker.rest(inbox.messages) == []
}

pub fn a_message_is_as_it_was_written_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let bytes = <<0, 1, 2, 255>>
  let headers = [#("one", bytes), #("one", <<>>)]
  let long = <<string.repeat("long", 1000):utf8>>
  let written = [
    broker.Written(1000, <<"key":utf8>>, headers, bytes),
    broker.Written(2000, <<>>, [], long),
  ]
  assert broker.write_with(broker, topic, 0, written, broker.Plain) == 0
  assert broker.write_with(broker, topic, 0, written, broker.Gzip) == 2
  let inbox = broker.inbox()
  let consumer = broker.consumer(broker, inbox, broker.group(), [topic])
  let root = broker.start(inbox, consumer)
  let read = broker.messages(inbox, 4)
  assert read
    == list.index_map(list.append(written, written), fn(one, offset) {
      prague.Message(
        topic:,
        partition: 0,
        offset:,
        at_ms: Some(one.at_ms),
        key: one.key,
        headers: one.headers,
        body: one.body,
      )
    })
  broker.stop_tree(root)
}

pub fn a_large_message_test() {
  use broker <- broker.with_broker
  let topic = broker.topic_with(broker, 1, [#("max.message.bytes", "5000000")])
  let group = broker.group()
  let large = string.repeat("large", 500_000)
  assert broker.write(broker, topic, 0, ["a"]) == 0
  assert broker.write(broker, topic, 0, [large]) == 1
  assert broker.write(broker, topic, 0, ["b"]) == 2
  let inbox = broker.inbox()
  let root = broker.start(inbox, broker.consumer(broker, inbox, group, [topic]))
  assert broker.bodies(inbox, 3) == ["a", large, "b"]
  broker.stop_tree(root)
  broker.placed(broker, group, topic, [#(0, 3)])
}

pub fn goes_on_from_the_groups_place_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
  assert broker.write(broker, topic, 0, numbered("a", 4)) == 0
  let first = broker.inbox()
  let root = broker.start(first, broker.consumer(broker, first, group, [topic]))
  assert broker.bodies(first, 4) == numbered("a", 4)
  assert prague.stop(first.name) == prague.Left(unfinished: 0)
  broker.stop_tree(root)
  broker.placed(broker, group, topic, [#(0, 4)])

  assert broker.write(broker, topic, 0, numbered("b", 2)) == 4
  let second = broker.inbox()
  let root =
    broker.start(second, broker.consumer(broker, second, group, [topic]))
  assert broker.next(second.group, "Assigned")
    == prague.Assigned([Partition(topic, 0, Some(4))])
  assert broker.bodies(second, 2) == numbered("b", 2)
  broker.stop_tree(root)
  assert broker.rest(second.messages) == []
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
  let group = broker.group()
  assert broker.write(broker, topic, 0, numbered("a", 4)) == 0
  let inbox = broker.inbox()
  let root = broker.start(inbox, patient(broker, inbox, group, topic))
  let assert [zero, one, two, three] = broker.dones(inbox, 4)
  two()
  one()
  broker.commit(inbox)
  zero()
  assert broker.commits(broker, group, topic, [#(0, 3)]) == [#(0, 3)]
  zero()
  three()
  assert broker.commits(broker, group, topic, [#(0, 4)]) == [#(0, 3), #(0, 4)]
  broker.stop_tree(root)
}

pub fn what_is_not_done_comes_again_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
  assert broker.write(broker, topic, 0, numbered("a", 4)) == 0
  let first = broker.inbox()
  let root = broker.start(first, patient(broker, first, group, topic))
  let assert [zero, one, two, three] = broker.dones(first, 4)
  let assert prague.Assigned(_) = broker.next(first.group, "Assigned")
  zero()
  two()
  let stopped = broker.meanwhile(fn() { prague.stop(first.name) })
  broker.ring(first, 5000)
  assert broker.await(stopped, "it to stop") == prague.Left(unfinished: 2)
  assert broker.next(first.group, "Released") == prague.Released(unfinished: 2)
  one()
  three()
  broker.stop_tree(root)
  three()
  broker.placed(broker, group, topic, [#(0, 1)])

  let second = broker.inbox()
  let root =
    broker.start(second, broker.consumer(broker, second, group, [topic]))
  assert broker.bodies(second, 3) == ["a1", "a2", "a3"]
  broker.stop_tree(root)
}

pub fn stopping_waits_for_what_is_in_hand_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 2)
  let group = broker.group()
  assert broker.write(broker, topic, 0, numbered("a", 3)) == 0
  assert broker.write(broker, topic, 1, numbered("b", 3)) == 0
  let inbox = broker.inbox()
  let root = broker.start(inbox, patient(broker, inbox, group, topic))
  assert list.length(broker.messages(inbox, 6)) == 6
  let dones = broker.dones(inbox, 6)
  let readers =
    broker.readers_of(broker.membership(inbox)) |> list.map(broker.ending)
  assert list.length(readers) == 2
  let stopped = broker.meanwhile(fn() { prague.stop(inbox.name) })
  broker.asked(inbox, 6000)
  list.each(dones, fn(done) { done() })
  assert broker.await(stopped, "it to stop") == prague.Left(unfinished: 0)
  list.each(readers, fn(ending) {
    assert broker.await(ending, "a reader to end") == process.Normal
  })
  broker.placed(broker, group, topic, [#(0, 3), #(1, 3)])
  assert broker.write(broker, topic, 0, ["more"]) == 3
  assert prague.stop(inbox.name) == prague.Left(unfinished: 0)
  broker.stop_tree(root)
  assert broker.rest(inbox.messages) == []
}

pub fn messages_in_a_handler_that_hangs_come_again_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
  assert broker.write(broker, topic, 0, numbered("a", 4)) == 0
  let inbox = broker.inbox()
  let consumer =
    broker.handling(broker, inbox, group, [topic], fn(message) {
      use done <- prague.Later
      process.send(inbox.messages, message)
      process.send(inbox.dones, done)
      case message.offset == 3 {
        True -> process.receive_forever(process.new_subject())
        False -> Nil
      }
    })
  let root = broker.start(inbox, consumer)
  assert list.length(broker.messages(inbox, 4)) == 4
  let assert prague.Assigned(_) = broker.next(inbox.group, "Assigned")
  let stopped = broker.meanwhile(fn() { prague.stop(inbox.name) })
  broker.ring(inbox, 6000)
  assert broker.await(stopped, "it to stop") == prague.Left(unfinished: 4)
  assert broker.next(inbox.group, "Released") == prague.Released(unfinished: 4)
  broker.stop_tree(root)

  let second = broker.inbox()
  let root =
    broker.start(second, broker.consumer(broker, second, group, [topic]))
  assert broker.next(second.group, "Assigned")
    == prague.Assigned([Partition(topic, 0, None)])
  assert broker.bodies(second, 4) == numbered("a", 4)
  broker.stop_tree(root)
}

fn lose_the_group(broker: Broker, inbox: Inbox, group: String) -> Nil {
  let assert [member] = broker.members(broker, group)
  broker.kill([broker.coordinator_of(broker.membership(inbox))])
  assert broker.next(inbox.connection, "Disconnected")
    == prague.Disconnected(prague.Lost("killed"), retry_in_ms: 1000)
  broker.expel(broker, group, member)
  broker.ring(inbox, 1000)
}

pub fn losing_the_group_is_news_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
  assert broker.write(broker, topic, 0, numbered("a", 4)) == 0
  let inbox = broker.inbox()
  let root = broker.start(inbox, patient(broker, inbox, group, topic))
  assert broker.bodies(inbox, 4) == numbered("a", 4)
  assert broker.next(inbox.connection, "Connected") == prague.Connected
  let assigned = broker.next(inbox.group, "Assigned")
  lose_the_group(broker, inbox, group)
  assert broker.next(inbox.group, "Released") == prague.Released(unfinished: 4)
  assert broker.next(inbox.group, "Assigned") == assigned
  assert broker.bodies(inbox, 4) == numbered("a", 4)
  broker.finish(inbox, 8)
  broker.stop_tree(root)
  broker.placed(broker, group, topic, [#(0, 4)])
}

pub fn a_reader_left_behind_moves_no_place_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
  assert broker.write(broker, topic, 0, numbered("a", 2)) == 0
  let inbox = broker.inbox()
  let tries = broker.counter()
  let stuck = process.new_subject()
  let consumer =
    broker.handling(broker, inbox, group, [topic], fn(message) {
      use done <- prague.Later
      process.send(inbox.dones, done)
      case message.offset == 1 && broker.count(tries) == 1 {
        True -> {
          let go_on = process.new_subject()
          process.send(stuck, #(process.self(), go_on))
          process.receive_forever(go_on)
        }
        False -> Nil
      }
    })
  let root = broker.start(inbox, consumer)
  let #(reader, go_on) = broker.receive(stuck, "a handler that is stuck")
  let assert [zero, _] = broker.dones(inbox, 2)
  zero()
  broker.kill([broker.membership(inbox)])
  broker.finish(inbox, 2)
  broker.placed(broker, group, topic, [#(0, 2)])
  let ending = broker.ending(reader)
  process.send(go_on, Nil)
  assert broker.await(ending, "the reader to end") == process.Killed
  broker.stop_tree(root)
  broker.placed(broker, group, topic, [#(0, 2)])
}

pub fn a_supervisor_that_stops_leaves_the_group_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
  assert broker.write(broker, topic, 0, numbered("a", 3)) == 0
  let inbox = broker.inbox()
  let root = broker.start(inbox, patient(broker, inbox, group, topic))
  let dones = broker.dones(inbox, 3)
  let assert prague.Assigned(_) = broker.next(inbox.group, "Assigned")
  let assert [member] = broker.members(broker, group)
  let stopping = broker.stopping(root)
  broker.asked(inbox, 6000)
  list.each(dones, fn(done) { done() })
  broker.stopped(stopping)
  broker.left(broker, group, member)
  assert broker.next(inbox.group, "Released") == prague.Released(unfinished: 0)
  broker.placed(broker, group, topic, [#(0, 3)])
}

pub fn a_handler_that_crashes_is_handed_the_message_again_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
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
  let root = broker.start(inbox, consumer)
  list.each([1000, 2000], fn(ms) {
    let assert prague.Interrupted(
      topic: interrupted,
      partition: 0,
      problem: prague.HandlerCrashed(exception),
      retry_in_ms:,
    ) = broker.next(inbox.reading, "Interrupted")
    assert interrupted == topic
    assert string.contains(string.inspect(exception), "on purpose")
    assert retry_in_ms == ms
    broker.ring(inbox, ms)
  })
  assert broker.bodies(inbox, 5) == ["a0", "a1", "a1", "a1", "a2"]
  broker.stop_tree(root)
  assert broker.rest(inbox.messages) == []
  assert broker.rest(inbox.reading) == []
  broker.placed(broker, group, topic, [#(0, 3)])
}

pub fn a_handler_that_crashes_once_it_is_done_is_handed_the_message_again_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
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
  let root = broker.start(inbox, consumer)
  broker.ring(inbox, 1000)
  assert broker.bodies(inbox, 4) == ["a0", "a1", "a1", "a2"]
  broker.stop_tree(root)
  broker.placed(broker, group, topic, [#(0, 3)])
}

pub fn reading_waits_for_the_handler_test() {
  use broker <- broker.with_broker
  let large = <<string.repeat("x", 300_000):utf8>>
  reading_waits(broker, broker.Written(0, <<>>, [], large))
  reading_waits(broker, broker.Written(0, <<>>, [#("large", large)], <<>>))
}

fn reading_waits(broker: Broker, message: broker.Written) -> Nil {
  let topic = broker.topic(broker, 1)
  let group = broker.group()
  let offsets =
    list.map(list.repeat([message], 14), broker.write_with(
      broker,
      topic,
      0,
      _,
      broker.Plain,
    ))
  assert list.last(offsets) == Ok(13)
  let inbox = broker.inbox()
  let self = process.self()
  let consumer =
    prague.Consumer(
      ..broker.handling(broker, inbox, group, [topic], fn(message) {
        case message.offset {
          0 -> broker.watch(self)
          _ -> Nil
        }
        use done <- prague.Later
        process.send(inbox.dones, done)
      }),
      backlog_bytes: 500_000,
    )
  let root = broker.start(inbox, consumer)
  let assert [one, two] = broker.dones(inbox, 2)
  assert broker.fetches() == []
  assert broker.size(one) < 1000
  one()
  let assert [three] = broker.dones(inbox, 1)
  assert broker.fetches() == [2]
  two()
  three()
  broker.finish(inbox, 11)
  broker.stop_tree(root)
  assert broker.fetches() == list.index_map(list.repeat(3, 12), int.add)
  broker.placed(broker, group, topic, [#(0, 14)])
}

fn refused_with(inbox: Inbox, consumer: prague.Consumer) -> prague.Problem {
  let root = broker.start(inbox, consumer)
  let assert prague.Disconnected(problem, retry_in_ms: 1000) =
    broker.next(inbox.connection, "Disconnected")
  broker.ring(inbox, 1000)
  assert broker.next(inbox.connection, "Disconnected")
    == prague.Disconnected(problem, retry_in_ms: 2000)
  broker.stop_tree(root)
  problem
}

pub fn a_wrong_password_is_news_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let inbox = broker.inbox()
  let consumer =
    broker.logged_in(broker, inbox, "reader", "wrong", broker.group(), topic)
  assert refused_with(inbox, consumer)
    == prague.LoginRefused(
      "Authentication failed: Invalid username or password",
    )
}

pub fn what_the_login_may_not_do_is_news_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let inbox = broker.inbox()
  let group = broker.unique("another")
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
  let inbox = broker.inbox()
  let root =
    broker.start(inbox, broker.consumer(broker, inbox, broker.group(), [topic]))
  assert broker.next(inbox.connection, "Disconnected")
    == prague.Disconnected(prague.NoSuchTopic(topic), retry_in_ms: 1000)
  broker.create_topic(broker, topic, 1, [])
  assert broker.write(broker, topic, 0, ["there"]) == 0
  broker.ring(inbox, 1000)
  assert broker.next(inbox.connection, "Connected") == prague.Connected
  assert broker.bodies(inbox, 1) == ["there"]
  broker.stop_tree(root)
}

pub fn certificates_are_checked_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 2)
  let group = broker.group()
  let authority = prague.CertificateFile(broker.authority)
  let inbox = broker.inbox()
  let unreachable = fn(host, why) {
    prague.Unreachable([#(Server(host, broker.tls_port), why)])
  }
  let over_tls = fn(host, trust) {
    broker.over_tls(broker, inbox, group, topic, host, trust)
  }
  assert refused_with(inbox, over_tls("localhost", prague.SystemCertificates))
    == unreachable("localhost", "TLS unknown_ca")
  assert refused_with(inbox, over_tls("127.0.0.1", authority))
    == unreachable("127.0.0.1", "TLS bad_certificate")
  let assert prague.Unreachable([#(Server("localhost", port), why)]) =
    refused_with(
      inbox,
      over_tls("localhost", prague.CertificateFile("/nowhere.pem")),
    )
  assert port == broker.tls_port
  assert string.contains(why, "nowhere.pem")

  assert broker.write(broker, topic, 0, ["a"]) == 0
  assert broker.write(broker, topic, 1, ["b"]) == 0
  let root = broker.start(inbox, over_tls("localhost", authority))
  assert list.sort(broker.bodies(inbox, 2), string.compare) == ["a", "b"]
  broker.stop_tree(root)
  broker.placed(broker, group, topic, [#(0, 1), #(1, 1)])
}

pub fn messages_that_are_not_kept_are_skipped_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
  assert broker.write(broker, topic, 0, numbered("a", 6)) == 0
  let first = broker.inbox()
  let root = broker.start(first, patient(broker, first, group, topic))
  let assert [zero, ..rest] = broker.dones(first, 6)
  assert list.length(rest) == 5
  zero()
  let stopped = broker.meanwhile(fn() { prague.stop(first.name) })
  broker.ring(first, 5000)
  assert broker.await(stopped, "it to stop") == prague.Left(unfinished: 5)
  broker.stop_tree(root)
  broker.placed(broker, group, topic, [#(0, 1)])
  broker.delete_before(broker, topic, 0, 4)

  let second = broker.inbox()
  let root =
    broker.start(second, broker.consumer(broker, second, group, [topic]))
  assert broker.next(second.reading, "Skipped")
    == prague.Skipped(topic:, partition: 0, place: Some(1))
  assert broker.bodies(second, 2) == ["a4", "a5"]
  broker.stop_tree(root)
  broker.placed(broker, group, topic, [#(0, 6)])
}

fn silence(inbox: Inbox) -> Nil {
  broker.suspend(broker.coordinator_of(broker.membership(inbox)))
  broker.suspend(broker.named(inbox, "_client"))
}

pub fn stopping_does_not_wait_for_a_silent_broker_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
  assert broker.write(broker, topic, 0, ["a"]) == 0
  let inbox = broker.inbox()
  let root = broker.start(inbox, broker.consumer(broker, inbox, group, [topic]))
  assert broker.bodies(inbox, 1) == ["a"]
  silence(inbox)
  let stopped = broker.meanwhile(fn() { prague.stop(inbox.name) })
  broker.ring(inbox, 3000)
  assert broker.await(stopped, "it to stop") == prague.Abandoned(unfinished: 0)
  broker.ring(inbox, 2000)
  broker.stop_tree(root)
}

pub fn a_supervisor_does_not_wait_for_a_silent_broker_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  let group = broker.group()
  assert broker.write(broker, topic, 0, ["a"]) == 0
  let inbox = broker.inbox()
  let root = broker.start(inbox, broker.consumer(broker, inbox, group, [topic]))
  assert broker.bodies(inbox, 1) == ["a"]
  silence(inbox)
  let stopping = broker.stopping(root)
  broker.ring(inbox, 3000)
  broker.ring(inbox, 2000)
  broker.stopped(stopping)
}

fn place(message: prague.Message) -> #(Int, Int) {
  #(message.partition, message.offset)
}

fn distinct(messages: List(prague.Message)) -> set.Set(#(Int, Int)) {
  list.map(messages, place) |> set.from_list
}

pub fn a_group_shares_its_partitions_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 4)
  let group = broker.group()
  let one = broker.inbox()
  let first_root =
    broker.start(one, broker.consumer(broker, one, group, [topic]))
  let assert prague.Assigned(all) = broker.next(one.group, "Assigned")
  assert list.length(all) == 4
  list.each([0, 1, 2, 3], fn(partition) {
    assert broker.write(broker, topic, partition, numbered("a", 3)) == 0
  })
  assert set.size(distinct(broker.messages(one, 12))) == 12

  let two = broker.inbox()
  let second_root =
    broker.start(two, broker.consumer(broker, two, group, [topic]))
  assert broker.next(one.group, "Released") == prague.Released(unfinished: 0)
  let assert prague.Assigned(some) = broker.next(one.group, "Assigned")
  let assert prague.Assigned(others) = broker.next(two.group, "Assigned")
  assert list.length(some) == 2
  assert list.length(others) == 2
  assert list.append(some, others)
    |> list.map(fn(partition) { #(partition.number, partition.from) })
    |> list.sort(fn(a, b) { int.compare(a.0, b.0) })
    == [#(0, Some(3)), #(1, Some(3)), #(2, Some(3)), #(3, Some(3))]
  list.each([0, 1, 2, 3], fn(partition) {
    assert broker.write(broker, topic, partition, numbered("b", 3)) == 3
  })
  assert set.size(distinct(broker.messages(one, 6))) == 6
  assert set.size(distinct(broker.messages(two, 6))) == 6

  assert prague.stop(one.name) == prague.Left(unfinished: 0)
  assert broker.next(two.group, "Released") == prague.Released(unfinished: 0)
  let assert prague.Assigned(all) = broker.next(two.group, "Assigned")
  assert list.length(all) == 4
  list.each([0, 1, 2, 3], fn(partition) {
    assert broker.write(broker, topic, partition, numbered("c", 3)) == 6
  })
  assert set.size(distinct(broker.messages(two, 12))) == 12
  broker.stop_tree(first_root)
  broker.stop_tree(second_root)
  assert broker.rest(one.messages) == []
  assert broker.rest(two.messages) == []
}

pub fn sharing_out_again_waits_for_what_is_in_hand_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 2)
  let group = broker.group()
  list.each([0, 1], fn(partition) {
    assert broker.write(broker, topic, partition, numbered("a", 3)) == 0
  })
  let one = broker.inbox()
  let first_root = broker.start(one, patient(broker, one, group, topic))
  assert list.length(broker.messages(one, 6)) == 6
  let assert prague.Assigned(_) = broker.next(one.group, "Assigned")
  let two = broker.inbox()
  let second_root =
    broker.start(two, broker.consumer(broker, two, group, [topic]))
  broker.asked(one, 6000)
  broker.finish(one, 6)
  assert broker.next(one.group, "Released") == prague.Released(unfinished: 0)
  let assert prague.Assigned([partition]) = broker.next(two.group, "Assigned")
  assert partition.from == Some(3)
  broker.stop_tree(first_root)
  broker.stop_tree(second_root)
  assert broker.rest(two.messages) == []
}

fn came_again(
  rounds: List(List(prague.Message)),
  before: set.Set(#(Int, Int)),
) -> Int {
  case rounds {
    [] -> 0
    [round, ..later] ->
      list.count(round, fn(message) { set.contains(before, place(message)) })
      + came_again(later, set.union(before, distinct(round)))
  }
}

type When {
  Committed
  AtOnce
}

type Scene {
  Scene(broker: Broker, topic: String, group: String, inbox: Inbox, when: When)
}

fn scene(broker: Broker, when: When) -> Scene {
  let topic = broker.topic(broker, 2)
  let group = broker.group()
  Scene(broker:, topic:, group:, inbox: broker.inbox(), when:)
}

fn consumer(scene: Scene) -> prague.Consumer {
  broker.consumer(scene.broker, scene.inbox, scene.group, [scene.topic])
}

fn round(scene: Scene, number: Int, before: List(prague.Message)) {
  list.each([0, 1], fn(partition) {
    assert broker.write(
        scene.broker,
        scene.topic,
        partition,
        numbered(int.to_string(number) <> ":", 5),
      )
      == number * 5
  })
  let each = { number + 1 } * 5
  let round = until(scene.inbox, before, each * 2)
  case scene.when {
    AtOnce -> round
    Committed -> {
      let places = [#(0, each), #(1, each)]
      broker.placed(scene.broker, scene.group, scene.topic, places)
      list.append(round, broker.rest(scene.inbox.messages))
    }
  }
}

fn until(
  inbox: Inbox,
  so_far: List(prague.Message),
  total: Int,
) -> List(prague.Message) {
  case set.size(distinct(so_far)) == total {
    True -> []
    False -> {
      let assert [message] = broker.messages(inbox, 1)
      [message, ..until(inbox, [message, ..so_far], total)]
    }
  }
}

fn rounds(
  scene: Scene,
  harms: List(fn(Scene) -> Nil),
  before: List(List(prague.Message)),
) -> List(List(prague.Message)) {
  let round = round(scene, list.length(before), list.flatten(before))
  let before = list.append(before, [round])
  case harms {
    [] -> before
    [harm, ..harms] -> {
      harm(scene)
      rounds(scene, harms, before)
    }
  }
}

fn ended(
  scene: Scene,
  root: process.Pid,
  rounds: List(List(prague.Message)),
) -> List(List(prague.Message)) {
  broker.stop_tree(root)
  let each = list.length(rounds) * 5
  let places = [#(0, each), #(1, each)]
  broker.placed(scene.broker, scene.group, scene.topic, places)
  let rounds = list.append(rounds, [broker.rest(scene.inbox.messages)])
  assert set.size(distinct(list.flatten(rounds))) == each * 2
  rounds
}

fn surviving(broker: Broker, when: When, harm: fn(Scene) -> Nil) -> Int {
  let scene = scene(broker, when)
  let root = broker.start(scene.inbox, consumer(scene))
  joined(scene)
  let rounds = rounds(scene, [harm], []) |> ended(scene, root, _)
  assert broker.next(scene.inbox.group, "Released")
    == prague.Released(unfinished: 0)
  assert broker.rest(scene.inbox.group) == []
  assert broker.rest(scene.inbox.connection) == []
  case when {
    Committed -> came_again(rounds, set.new())
    AtOnce -> {
      let all = list.flatten(rounds)
      list.length(all) - set.size(distinct(all))
    }
  }
}

fn joined(scene: Scene) -> Nil {
  assert broker.next(scene.inbox.connection, "Connected") == prague.Connected
  assigned(scene)
}

fn assigned(scene: Scene) -> Nil {
  let assert prague.Assigned(partitions) =
    broker.next(scene.inbox.group, "Assigned")
  assert list.length(partitions) == 2
}

fn kill_client(scene: Scene) -> Nil {
  broker.kill([broker.named(scene.inbox, "_client")])
  assert broker.next(scene.inbox.connection, "Disconnected")
    == prague.Disconnected(prague.Lost("killed"), retry_in_ms: 1000)
  broker.ring(scene.inbox, 1000)
  assert broker.next(scene.inbox.connection, "Connected") == prague.Connected
}

fn kill_connection(scene: Scene) -> Nil {
  broker.kill([broker.named(scene.inbox, "_connection")])
  assert broker.next(scene.inbox.group, "Released")
    == prague.Released(unfinished: 0)
  joined(scene)
}

fn leave_a_client_behind(scene: Scene) -> Nil {
  broker.suspend(broker.named(scene.inbox, "_client"))
  kill_connection(scene)
}

fn kill_membership(scene: Scene) -> Nil {
  broker.kill([broker.membership(scene.inbox)])
  assigned(scene)
}

fn kill_coordinator(scene: Scene) -> Nil {
  lose_the_group(scene.broker, scene.inbox, scene.group)
  let assert prague.Released(_) = broker.next(scene.inbox.group, "Released")
  assigned(scene)
}

fn reader(scene: Scene) -> process.Pid {
  let assert [reader, _] = broker.readers_of(broker.membership(scene.inbox))
  reader
}

fn kill_reader(scene: Scene) -> Nil {
  broker.kill([reader(scene)])
  assigned(scene)
}

fn kill_fetcher(scene: Scene) -> Nil {
  broker.kill([broker.fetcher_of(reader(scene))])
  let assert prague.Interrupted(problem:, retry_in_ms: 1000, ..) =
    broker.next(scene.inbox.reading, "Interrupted")
  assert problem == prague.Lost("killed")
  broker.ring(scene.inbox, 1000)
}

fn kill_connections(scene: Scene) -> Nil {
  let assert [member] = broker.members(scene.broker, scene.group)
  let connections = broker.connections_below(broker.membership(scene.inbox))
  assert list.length(connections) == 3
  broker.kill(connections)
  broker.expel(scene.broker, scene.group, member)
  assert broker.next(scene.inbox.group, "Released")
    == prague.Released(unfinished: 0)
  assigned(scene)
}

pub fn killing_the_client_test() {
  use broker <- broker.with_broker
  assert surviving(broker, Committed, kill_client) == 0
}

pub fn killing_the_connection_test() {
  use broker <- broker.with_broker
  assert surviving(broker, Committed, kill_connection) == 0
}

pub fn leaving_a_client_behind_test() {
  use broker <- broker.with_broker
  assert surviving(broker, Committed, leave_a_client_behind) == 0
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
  assert surviving(broker, AtOnce, kill_membership) <= 20
}

pub fn killing_the_coordinator_at_once_test() {
  use broker <- broker.with_broker
  assert surviving(broker, AtOnce, kill_coordinator) <= 10
}

pub fn killing_a_fetcher_at_once_test() {
  use broker <- broker.with_broker
  assert surviving(broker, AtOnce, kill_fetcher) == 0
}

pub fn starting_again_makes_no_names_test() {
  use broker <- broker.with_broker
  let scene = scene(broker, AtOnce)
  let root = broker.start(scene.inbox, consumer(scene))
  joined(scene)
  let atoms = broker.atoms()
  let harms = [
    kill_client,
    kill_connection,
    kill_membership,
    kill_coordinator,
    kill_fetcher,
  ]
  let rounds =
    rounds(scene, list.flat_map(harms, list.repeat(_, 2)), [])
    |> ended(scene, root, _)
  assert list.length(rounds) == 12
  assert broker.names_since(atoms) == []
}

pub type Patient {
  Timeout(seconds: Int, run: fn() -> Nil)
}

pub fn restarting_the_broker_test_() -> Patient {
  use <- Timeout(300)
  use broker <- broker.with_broker
  let scene = scene(broker, Committed)
  let root = broker.start_as_usual(consumer(scene))
  joined(scene)
  let restart = fn(scene: Scene) {
    let assert [member] = broker.members(broker, scene.group)
    let membership = broker.membership(scene.inbox)
    broker.restart(broker, scene.topic, 2)
    broker.expel(broker, scene.group, member)
    assert process.is_alive(membership)
  }
  let rounds = rounds(scene, [restart], []) |> ended(scene, root, _)
  assert came_again(rounds, set.new()) == 0
}

pub fn what_cannot_be_read_is_news_test() {
  use broker <- broker.with_broker
  let topic = broker.topic(broker, 1)
  assert broker.write(broker, topic, 0, ["a"]) == 0
  let b = broker.Written(0, <<>>, [], <<"b":utf8>>)
  assert broker.write_with(broker, topic, 0, [b], broker.Zstd) == 1
  let inbox = broker.inbox()
  let root =
    broker.start(inbox, broker.consumer(broker, inbox, broker.group(), [topic]))
  assert broker.next(inbox.reading, "Interrupted")
    == prague.Interrupted(
      topic:,
      partition: 0,
      problem: prague.Unreadable("undef in ezstd"),
      retry_in_ms: 1000,
    )
  use <- broker.with_zstd
  broker.ring(inbox, 1000)
  assert broker.bodies(inbox, 2) == ["a", "b"]
  broker.stop_tree(root)
}
