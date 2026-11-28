import gleam/list
import prague/internal/ledger

fn with(offsets: List(Int)) -> ledger.Ledger {
  list.fold(offsets, ledger.new(), fn(ledger, offset) {
    ledger.hand_over(ledger, offset, 10)
  })
}

fn moves(handed: List(Int), done: List(Int)) -> List(Result(Int, Nil)) {
  list.map_fold(done, with(handed), ledger.finish).1
}

pub fn the_place_moves_past_each_in_order_test() {
  assert moves([1, 2, 3], [1, 2, 3]) == [Ok(1), Ok(2), Ok(3)]
}

pub fn the_place_waits_for_the_first_that_is_not_done_test() {
  assert moves([1, 2, 3], [3, 2, 1]) == [Error(Nil), Error(Nil), Ok(3)]
  assert moves([1, 2, 3, 4], [2, 1, 4, 3])
    == [Error(Nil), Ok(2), Error(Nil), Ok(4)]
}

pub fn offsets_can_have_holes_test() {
  assert moves([10, 14, 99], [14, 10, 99]) == [Error(Nil), Ok(14), Ok(99)]
}

pub fn one_that_is_not_known_changes_nothing_test() {
  assert moves([5, 6], [4, 7, 5, 5, 6])
    == [Error(Nil), Error(Nil), Ok(5), Error(Nil), Ok(6)]
}

pub fn more_come_while_some_are_not_done_test() {
  let ledger = with([1, 2])
  let #(ledger, moved) = ledger.finish(ledger, 2)
  assert moved == Error(Nil)
  let ledger = ledger.hand_over(ledger, 3, 1)
  let #(ledger, moved) = ledger.finish(ledger, 3)
  assert moved == Error(Nil)
  assert ledger.unfinished(ledger) == 1
  let #(ledger, moved) = ledger.finish(ledger, 1)
  assert moved == Ok(3)
  assert ledger.unfinished(ledger) == 0
  let ledger = ledger.hand_over(ledger, 4, 1)
  let #(ledger, moved) = ledger.finish(ledger, 4)
  assert moved == Ok(4)
  assert ledger.unfinished(ledger) == 0
}

pub fn what_is_not_done_is_so_large_test() {
  let ledger =
    ledger.new() |> ledger.hand_over(1, 100) |> ledger.hand_over(2, 30)
  assert ledger.bytes(ledger) == 130
  let ledger = ledger.finish(ledger, 1).0
  assert ledger.bytes(ledger) == 30
  let ledger = ledger.finish(ledger, 1).0
  assert ledger.bytes(ledger) == 30
  let ledger = ledger.finish(ledger, 2).0
  assert ledger.bytes(ledger) == 0
}
